# 跨语言实施与验收

基线为 `9253eaf`（W-05），目录迁移提交为 `3731b8a`，原生 SDK 实现提交为 `7a9d851`。历史归档任务保留原记录；新增语言按共享 spec 验收，初始化 package/crate 或编译通过不代表整个 change 完成。

| Change / 共享合同 | TypeScript | Python | Rust |
|---|---|---|---|
| build-durable-generation / session-service、generation-channel | 179 项全量回归基线通过 | 已实现；回归通过 | 已实现；回归通过 |
| add-tool-workflows / workflow-channel、tool-conversations | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-interactive-channel / interactive-channel | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-loop-channel / loop-channel | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-blocking-compaction / tool-conversations 增量 | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-supervised-delegation / conversation-delegation | 已实现；283 项回归及 tarball 消费通过 | 已实现；384 项回归及双 wheel 消费通过 | 已实现；默认 151 / MCP 156 项及双 crate 消费通过 |
| add-session-configuration / session-configuration | 已实现；315 项及 tarball 消费通过 | 已实现；411 项及默认/MCP wheel 消费通过 | 已实现；默认 171 / MCP 176 项及 crate 消费通过 |
| audit-session-configuration-boundaries / 配置边界复核 | 320 项及 tarball 消费通过 | 416 项及默认/MCP wheel 消费通过 | 默认 177 / MCP 182 项及 crate 消费通过 |

## 配置接纳、权限与预算对抗复核（2026-10-27）

以 `3f8df18` 为基线，[审查记录](native-sdk-audit.md#会话配置与委派预算提交边界复核2026-10-27)保存实际反例、修复及测试入口。根合同明确授权等待期间更新默认值时重新授权、原输入的幂等读取，以及共享逻辑额度独立于宿主原 turn/重试上限；仍为初始 schema `0.1.0`。

| 实现 | 最终回归 | 源码外消费 |
|---|---|---|
| TypeScript | **320 项**；配置及本轮审查专项共 **24 项** | 实际 tarball **1 项**，默认无 MCP 与显式 MCP，含完整配置/竞争 fixture |
| Python | **416 项** | 默认及 MCP extra 的 sdist→wheel 均通过，完整配置/竞争 fixture 与委派消费者通过 |
| Rust | 默认 **177 项**／MCP **182 项**，均含 3 项 doctest；fmt、examples 通过 | 实际 crate 默认 **4 项**／MCP **5 项**消费者及完整配置/竞争 fixture 通过 |

Rust 外部输入及 loop 定时输入现在先授权捕获的选择，锁内重比后才接纳；ask 超额时不冻结请求。TypeScript/Python 恢复同一 safe ToolCall 时保留宿主原重试额度，业务取消仍不可恢复执行。三语言对迟到的重复 ID 重新检查原输入 read 权限；无输入的 metadata read 不要求默认模型，生成接纳与成果读取分别检查待选及原冻结模型。Python 还在组合预算运算前拒绝非法 limits 形状。

共同对照复跑 **69 组**既有场景及[配置 fixture](../scripts/configuration-contract-fixture.md)的队列、模型额度、工具额度、授权竞争四个场景。新增竞争验证 B 被拒绝时零接纳/零派发，同 ID 后续以 B 完成且冷读取不重采样；与真实分发包中的同一公开 API 适配程序使用相同预期。结果由[共同检查](../scripts/check-configuration-contract.py)及各原生失败/恢复测试验证。

[本 change](../openspec/changes/archive/2026-10-27-audit-session-configuration-boundaries/tasks.md)完成三语言补齐后归档。包及 schema 版本仍为 `0.1.0`；本轮仅为受控模型、本机/MCP、本地关闭与恢复验证，没有扩大真实 provider/IAM 验收。最后清理本项目 Rust target，释放 **4.8 GiB**，保留锁文件及全局缓存。

## 会话受限配置与输入树预算（2026-10-27）

[共同合同](../openspec/specs/session-configuration/spec.md) 定义 channel 显式开放的 conversation 指令预设、模型、输出预算、工具、输入预算、委派限制和 skills。GET/PUT `/configuration` 只返回选项及选择元数据，configure 独立授权。会话默认值随分支保存，已接纳输入和其子项、ask、压缩、重试及恢复沿用原冻结选择。新 session 读取最新 SKILL.md，既有 session 使用原目录快照，删除源目录后仍能恢复。

| 实现 | 最终回归 | 实际分发产物消费 |
|---|---|---|
| TypeScript | `npm test` **315 项**，含配置专项 **19 项**；类型构建通过 | tarball **1 项**，源码外安装、默认无 MCP 与显式 MCP；完整配置 fixture 结果断言通过 |
| Python | pytest **411 项** | sdist→wheel，默认和 MCP extra 均在源码外新 venv 消费，完整配置 fixture 结果断言通过 |
| Rust | 默认 **171 项**／MCP **176 项**，含 3 项 doctest；examples 构建及 fmt 通过 | 实际 crate 解包至源码外，默认/MCP 消费及完整配置 fixture 结果断言通过 |

对抗审查修复并验证：配置读写权限分离；更新未来默认值不依赖旧模型或历史工具成果权限；关闭/恢复期间的更新不能越过提交资格；排队输入冻结；主 conversation 工具出生上限和配置重置；创建提示与实际调用使用同一代数限制；delegate、workflow 直接请求和 ask 使用所属输入模型、预算及技能正文；当前及历史技能来源继续参与执行/读取授权。共享模型／工具额度从原请求与 ToolCall 事实派生，最后额度竞争、超额工具不执行、根输入停止、配对回执和冷恢复均有受控验证。

同轮共同回归：[HTTP](../scripts/check-http-contract.py) 15 组、[workflow](../scripts/check-workflow-contract.py) 15 组、[timeline](../scripts/check-timeline-contract.py) 4 组、[Journal](../scripts/check-journal-contract.py) 8 组、[模型/用量](../scripts/check-model-usage-contract.py) 23 组、[委派](../scripts/check-delegation-contract.py) 4 组，合计 **69 组**。新增[配置检查](../scripts/check-configuration-contract.py)比较队列冻结、整树模型额度和整树工具额度三个场景，三语言结果一致；共同检查及实际包消费均断言真实公开 API/协议结果。配置检查已接入 CI，没有宣称远端 CI 已运行。

根合同、语言约束和实现同步完成；[change](../openspec/changes/archive/2026-10-27-add-session-configuration/tasks.md) 归档。整体、三语言包及 11 项共同 schema 保持首次正式发布前的 **0.1.0**；没有发布 registry，也不提供旧内部日志自动迁移。验证范围为受控模型、本机/MCP 与本地进程恢复，未扩大真实 provider 联调范围。完成共同检查后清理本项目 Rust target，释放 **5.5 GiB**，保留锁文件和全局缓存。

## 父子 conversation 委派（2026-10-27）

[共同合同](../openspec/specs/conversation-delegation/spec.md) 先于三语言实现更新。workflow 父调查、interactive 主 turn 和 loop 调查复用原 conversation/ToolCall；创建立即返回，多个 child 并行，父级使用 create/observe/cancel 与 ask/send 协调。IDLE 挂起原观测调用，通过提交通知唤醒，没有轮询采样或额外模型 attempt；ask 是计入发送方原模型额度和 submission 的无工具请求。

| 实现 | 本轮验证 | 实际分发产物 |
|---|---|---|
| TypeScript | `npm test` 283 项，其中委派 13 项；原生 spec strict 通过 | `npm run test:package` 1 项；源码外 tarball 消费双模式委派，默认无 MCP，显式 MCP 路径通过 |
| Python | pytest 384 项，其中委派 15 项；原生 OpenSpec 3/3 | 默认及 MCP extra 的 sdist→wheel 非 editable 消费通过，均运行双模式委派 |
| Rust | `cargo test --locked` 151 项、MCP 156 项，其中委派 11 项；fmt 与原生 OpenSpec 3/3 | 实际 `.crate` 解包至源码外，默认 4 项、MCP 5 项消费者通过，包含双模式委派 |

[check-delegation-contract.py](../scripts/check-delegation-contract.py) 对两种 channel 比较真实重叠创建、观测终态、ask 回答及次数、最深代创建工具隐藏，三语言结果一致。原生专测补充单许可等待、伪造创建拒绝、容量/稳定 key、越级控制、局部失败/取消、迟到工具结果、send/end 竞争、冻结 ask、关闭重开、原 ID 与原期限恢复、主公开流隔离和 full/hot 损坏记录拒绝。三语言共同 workflow 回归 15 组、HTTP/SSE/取消/SIGKILL 恢复 15 组结果一致。

对抗审查补齐并验证：内部消息的接收目标与原 call 参数绑定；嵌套 ask 保留原工具来源；send 同时检查接收方出生能力与当前读取权，原来源随接收、消费和再次转述保留；ask 在冻结请求同批占用发送方 maxModelCalls。观察 ID 上限统一为 100，不静默截断。所有改动归入首次正式发布前的 0.1.0，未发布 registry、未递增包或 schema 版本。

上述全量与包消费后，最后统一空 targets 边界：允许空映射，用合法的拒绝全部目标 schema 代替空 enum。TypeScript 委派 13 项、Python 2 项定点、Rust 委派 12 项再次通过；没有把这次定点验证记成重跑全部测试或重新打包。

以上为受控本地验证及实际分发消费，没有新增真实 provider/IAM/远端 MCP 联调或主机断电证据。各语言实现细节与逐项测试见对应 docs；原历史归档计数保持不变。[本 change](../openspec/changes/archive/2026-10-27-add-supervised-delegation/tasks.md) 已归档；共同验证后清理本项目 Rust target 4.4 GiB，保留锁文件与全局缓存。

每列完成须核对 SDK/HTTP、当前权限、持久接纳和原 ID 去重、冻结请求及原期限/额度恢复、取消与关闭竞争、工具结果未知及证据持久化、历史与工具配对、消息分页/SSE、预算与压缩采用。具体测试组织、示例及命令见 [TypeScript](../typescript/docs/development.md)、[Python](../python/docs/development.md)、[Rust](../rust/docs/development.md)。本表只汇总共同合同的交付状态。

真实 BYOK 联调仅在 TypeScript 的限定 BigModel endpoint 通过。其他语言的受控模型、HTTP 和 MCP fixture 不应表述为真实 provider 联调。

## 原生 SDK 首次交付验证（2026-10-26，历史记录）

- TypeScript：179 项通过；SDK 自引用导入和发布包代码/类型声明核对通过。
- Python：45 项通过；受控 generation 示例通过，wheel/sdist 构建成功。
- Rust：包含 MCP 的 37 项测试通过；示例编译及受控 generation 示例通过。

Python 的 [运行时](../python/tests/test_runtime.py)、[停止/授权/恢复边界](../python/tests/test_boundaries.py)、[压缩恢复](../python/tests/test_compaction_recovery.py)、[读取快照](../python/tests/test_read_snapshot.py)、[HTTP/SSE](../python/tests/test_http.py)、[日志](../python/tests/test_journal.py)、[模型协议](../python/tests/test_protocol.py) 和 [MCP](../python/tests/test_mcp.py) 测试分别覆盖上述合同。

Rust 的 [运行时](../rust/tests/runtime.rs)、[压缩与工具恢复](../rust/tests/recovery.rs)、[读取快照](../rust/tests/read_snapshot.rs)、[HTTP/SSE](../rust/tests/http_sessions.rs)、[HTTP 错误](../rust/tests/http.rs)、[日志](../rust/src/internal_tests/journal.rs)、[模型协议](../rust/tests/protocol.rs) 和 [MCP](../rust/tests/mcp.rs) 测试分别覆盖上述合同。

新增语言的 Dockerfile 提供部署配方，本次未构建或运行这两个镜像。验证范围不包含真实 provider、IAM 接入、跨语言数据卷互开或容量承诺。

## 后续对抗性审查

基于 `accc107` 的逐项审查发现了首次回归未覆盖的取消、恢复、workflow 并发、正文事件与摘要来源偏差，已修复并补齐回归。该轮验证为 TypeScript 182 项、Python 76 项、Rust 64 项，7 项 OpenSpec 规格校验通过。具体问题、对应规格与测试见[审查记录](native-sdk-audit.md)。该轮按既有规格修正实现，不新增共享能力。

文档分层整理只调整规格和说明的归属，没有重新运行上述运行时验收。语言实现约束分别见 [TypeScript](../typescript/openspec/README.md)、[Rust](../rust/openspec/README.md)、[Python](../python/openspec/README.md)；本表不要求三种语言复制模块树或内部机制。

## 语言原生架构调整（2026-10-26）

第一轮完成四个语言内部 change，保留共同 HTTP 字段、接纳、停止和恢复合同。实现决策及故障证据保存在各语言目录。

| 语言 | 已完成并归档的 change | 验证 |
|---|---|---|
| TypeScript | [可选 MCP 子路径](../typescript/openspec/changes/archive/2026-10-26-make-mcp-optional/proposal.md)：核心 SDK 可独立安装，MCP 从 `solaris-agent/mcp` 导入 | 全量 182 项、真实打包消费 1 项和类型检查通过；消费测试覆盖未安装及显式安装 MCP |
| Rust | [共享不可变记录快照](../rust/openspec/changes/archive/2026-10-26-share-record-snapshots/proposal.md)：后续提交不会改变既有读取或冻结请求 | 全 feature 68 项、默认 examples 检查与 server 构建通过；覆盖长历史共享、拒绝提交、写入失败、取消、失权和工具配对 |
| Python | [日志进程持久性](../python/openspec/changes/archive/2026-10-26-fix-journal-process-durability/proposal.md)、[模型 HTTP 客户端复用](../python/openspec/changes/archive/2026-10-26-reuse-model-http-client/proposal.md) | 全量 91 项通过；覆盖接纳及完成后 SIGKILL、短写和失败不发布、凭证与 Cookie 隔离、取消和关闭释放、101 请求无额外连接池排队 |

[共同 HTTP 检查](../scripts/check-http-contract.py) 在该轮三语言实现上通过：相同请求的 13 组稳定可观察结果一致。检查同时覆盖观察断开、成功与取消的先后、截断输出、完成后 SIGKILL 不重采样，以及在途 SIGKILL 后以相同冻结请求恢复；模型调用次数也参与比较。运行方法与范围见[开发入口](development.md#同一-http-合同的三语言检查)。这项检查使用本地模型 fixture；不代表所有 channel 的行为等价证明，也不扩大到真实 provider、IAM、Docker 或主机断电验收。

该轮根层与语言层规格及活动 change 共 15 项 strict 校验通过，四个新归档也单独通过 strict 校验；171 篇 Markdown 的 740 个本地链接检查通过。验证结束后已清理本项目 Rust `target/`（1.6 GiB），保留锁文件及全局依赖缓存。

该轮另将五项架构债务拆成独立 change，当时未实施。后续处理与验收如下，前述历史测试计数保留不变。

## 五项架构债务处理（2026-10-26）

五项分别完成评估、必要实现和对抗审查后归档。没有新增共享功能；语言内部结构可以不同，合法公开字段、接纳、停止和恢复语义保持共同合同。

| 独立 change | 最终决策与交付 | 验证重点 |
|---|---|---|
| TypeScript [官方模型 SDK 评估](../typescript/openspec/changes/archive/2026-10-26-evaluate-official-model-sdk/proposal.md) | 保留当前 fetch/SSE 实现，未引入候选生产依赖；评估完成不等于 SDK 迁移 | 官方 `openai@7.43.0` 与当前实现的 33 组同字节对照；typed stream 丢失终止证据，raw Response 保留字节但不能省去现有解析责任。实验及取舍见[评估记录](../typescript/docs/model-sdk-evaluation.md) |
| TypeScript [core 职责拆分](../typescript/openspec/changes/archive/2026-10-26-separate-core-runtime-concerns/proposal.md) | 持久记录类型、只读投影和唯一校验实现形成内部模块，运行状态及调度仍由 core 持有 | 迁出表达式及保留执行分支逐字比对，模块无反向依赖；损坏日志、冻结请求、取消/恢复、观察权限和工具配对回归 |
| Rust [阻塞存储隔离](../rust/openspec/changes/archive/2026-10-26-isolate-blocking-storage/proposal.md) | 异步 runtime 隔离文件等待，同 session 仍按单一提交顺序发布 | 慢重放期间其他 session 公开读取可推进；取消等待不遗失写入，close 接管在途操作，旧调用不越过关闭，部分写入不发布，附件配对保持 |
| Rust [模型 attempt 类型化](../rust/openspec/changes/archive/2026-10-26-type-core-records/proposal.md) | 以工作类型和互斥终态承接模型登记、重试、累计 usage 及摘要额度；JSON 日志仍为唯一持久事实 | 旧合法 wire fixture 往返、未知计量和扩展字段保留；拒绝损坏字段及冲突状态，验证 serde 不吞错或覆盖类型化新值。不宣称整个 core 已类型化 |
| Python [存储移出事件循环](../python/openspec/changes/archive/2026-10-26-move-storage-off-event-loop/proposal.md) | 文件等待在线程执行，资格检查、候选构造及记录/事件发布仍归事件循环 | 短写、部分写和完整落盘后结果不明；重复取消、同 session 排队重查、关闭接管、工厂卷归属、旧 loop 恢复失效，以及大附件配对后真实 SIGKILL 恢复 |

最终原生验收：TypeScript `npm test` **182/182**，类型检查与真实打包消费者 **1/1**；Rust `cargo test --locked --all-features` **78 项**，全 feature examples 检查及默认 server 构建通过；Python `python/.venv/bin/python -m pytest -q python/tests` **115 项**。各 change 保存各自执行时的测试计数和失败路径证据。

独立审查后再次运行 [check-http-contract.py](../scripts/check-http-contract.py)，最终三语言的 **13 组稳定公开结果一致**，包括 HTTP 错误与字段、接纳去重、SSE 观察断开、取消与成功顺序、截断输出、完成后 SIGKILL 不重采样、在途冻结请求恢复及模型调用次数。此前还分别验证 TypeScript/Rust 存储候选和 TypeScript/Python 候选，最终结果以三语言同轮检查为准。

慢文件 fixture 证明调度隔离，不代表生产吞吐或尾延迟承诺。Python 提交校验/编码仍占用事件循环，线程回放仍受 GIL 影响；Rust 单 session 读取仍等待其存储事务。具体测量和资源边界见各语言文档。真实 provider、IAM、Docker、跨语言数据卷和主机断电的验收范围没有扩大。

归档后，根层与语言层当前规格 **10/10**、三个语言目录的归档 change **9/9** 均通过 strict 校验；172 篇 Markdown 的 789 个本地链接及代码围栏检查通过，`git diff --check` 无错误。最终联测后已清理本项目 Rust `target/`（2.1 GiB），保留锁文件和全局依赖缓存。

## 核心 SDK 包边界与分发验收（2026-10-26）

[prepare-consumable-core-sdk](../openspec/changes/archive/2026-10-26-prepare-consumable-core-sdk/proposal.md) 收敛三语言公开入口，业务项目通过包依赖获得核心更新。TypeScript 工厂只提供服务操作；Python 将服务和 workflow 控制状态标为私有并隔离装配定义；Rust 通过私有模块及根导出保留扩展接口。共同 HTTP、数据和恢复语义保持原合同；详细发现、修复和验收边界见[审查记录](native-sdk-audit.md#核心包边界复核初始-010)。

整体、三语言包及六项共同 schema 均为 **0.1.0**。这些是首次正式发布前的实现与本地消费验证，没有递增版本、创建发布 tag 或发布到 registry。

| 实现 | 本轮回归 | 实际包消费者 |
|---|---|---|
| TypeScript | `npm test` **182/182**、`npm run check` 通过 | tarball 消费 **1/1**，含默认无 MCP 与显式 MCP、公开类型负例、原选项/工具突变、generation 与 workflow/native tool、关闭重开与原 ID 去重 |
| Python | pytest **118 项**通过 | 从真实 sdist 构建 wheel，干净 venv 非 editable 安装；默认与 MCP extra 均通过，执行 generation、workflow/native tool，验证工具结果及已完成工作重开去重 |
| Rust | 默认 **80 项**、全 feature **84 项**通过；含 3 项私有模块编译失败文档测试；默认及全 feature examples 检查、server 构建、fmt 通过 | 解包实际 `.crate`，独立 consumer 默认 **2 项**、MCP **3 项**通过；公开 trait、generation、workflow/native tool、关闭重开与显式恢复、原 ID 去重 |

最终同轮 [HTTP 检查](../scripts/check-http-contract.py) 三语言 **13 组稳定结果一致**，覆盖 generation 的 HTTP/SSE、接纳去重、观察断开、取消顺序、截断输出及 SIGKILL 后已完成结果和冻结请求恢复。该检查不扩展为所有 channel 的行为等价证明或真实 provider 验收。

`check-release.py --tag v0.1.0` 通过，错误 tag `v0.2.0` 按预期拒绝。CI YAML、构建路径和包消费顺序已审查，实际 npm tarball、wheel/sdist、crate 已生成至本地 `dist/sdk/`；未在远端执行 GitHub Actions。归档后当前根层/语言层规格 **10/10** strict 通过，根目录 7 项归档任务完成检查通过；176 篇 Markdown 的 822 个本地文件链接及代码围栏检查通过，`git diff --check` 无错误。最终清理本项目 Rust `target/`，释放约 **5.9 GiB**，保留锁文件和全局依赖缓存。

## Workflow 工具事实与 end 交付（2026-10-26）

[add-committed-tool-facts](../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) 与 [add-workflow-end-tool](../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) 完成三语言实现、独立对抗复核和实际分发包消费后归档。共同规格定义本机/MCP 一致的执行事实、有界只读、必备 end、自动完成提示、候选关联与停止/恢复；语言层规格与 docs 分别描述类型、协程、所有权和持久提交机制。以下记录不改写前文历史计数。

| 实现 | 最终回归 | 实际包消费者 |
|---|---|---|
| TypeScript | `npm test` **205/205**，`npm run check` 通过 | 真实 tarball **1/1**；默认无 MCP 与安装可选 peer 后的受控 HTTP MCP，取证、end、公开事实/值读取、重开只读 |
| Python | pytest **160 项**通过，含 **42 项**新调查/事实测试 | 从 sdist 构建 wheel，源码外干净 venv；默认无 MCP 的 Sentinel 形态三阶段流程及 MCP extra 均通过，父流程按候选和事实门控 |
| Rust | 默认 **95 项**／MCP **100 项**通过，含 3 项 compile-fail doctest；server/workflow 示例构建及 fmt 通过 | 实际 `.crate` 解包至源码外，默认 **2 项**／MCP **3 项**消费者通过 |

最终同轮 [workflow 检查](../scripts/check-workflow-contract.py) **10 组**场景全部通过；[HTTP 检查](../scripts/check-http-contract.py) **13 组**稳定结果三语言一致。前者覆盖直接 end、本机取证、明确失败、结果未知、无效参数纠正、混合/多个 end、文本停止、缺少 schema、拒绝 end，同时比较真实提示/工具定义、候选来源、调用次数与重开后的固定事实边界。分页、撤权、停止和各提交边界恢复由原生测试补足，具体修复见[审查记录](native-sdk-audit.md#workflow-end-与工具事实复核初始-010)。

整体、三语言包及共同 schema 仍为初始 **0.1.0**。已生成最新 `dist/sdk/` 产物，核对其中 TypeScript 构建文件、Python 源码及 Rust 源码与最终实现一致；本地打包不构成正式发布。验证后已清理本项目 Rust `target/`，保留 Cargo.lock、分发产物及全局依赖缓存。本轮只记录受控模型/native/MCP 与本地进程恢复，没有扩展真实联调范围。

归档后，根层及语言层当前规格 **10/10** strict 校验通过；根目录 **9 项**、语言目录合计 **9 项**归档任务完成检查通过。两个新增 change 归档前均通过 strict 校验，由 OpenSpec 合并共 **9 项**新增 requirement。185 篇 Markdown 的 897 个本地文件链接检查通过，`git diff --check` 无错误，`check-release.py --tag v0.1.0` 确认三种包/锁文件和六项共同 schema 映射一致。

## 遗漏 end 的有限纠正（2026-10-27）

[correct-missing-workflow-end](../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) 在原 workflow／loop 调查内纠正正常无工具文本停止。非空原文、固定 system 反馈和消费原请求位置同批保存；后续采样沿原调用额度、期限和上下文预算，有效 end 才完成。未新增通用 resume、公开 API 或配置；旧终态不复活，SDK 不重执行已完成的同一次工具调用。

| 实现 | 最终回归 | 实际包消费者 |
|---|---|---|
| TypeScript | 全量 **227/227**，专项 **22/22**，类型检查通过 | tarball **1/1**，覆盖默认无 MCP 与可选 MCP；本机取证后文本停止、反馈、end 及重开 |
| Python | 全量 **189 项**，专项 **29 项**；含下一冻结请求启动后真实 SIGKILL 恢复 | 从实际 sdist 构建 wheel，默认与 MCP extra 均在源码目录外安装消费通过 |
| Rust | 默认 **102 项**／MCP **107 项**，均含 3 项 compile-fail doctest；示例构建及 fmt 通过 | 实际 crate 源码外消费默认 **2 项**／MCP **3 项**通过 |

三位 Sol agent 分别实现，交叉审查与父代理复核修复了反馈被压缩误认成用户输入、授权等待跨过子期限时的停止优先级、成功 child 在父检查点恢复时被追溯取消的问题。原结果、纠正批次、下一冻结请求恢复均有测试；详见[审查记录](native-sdk-audit.md#遗漏-end-纠正复核2026-10-27)。

冻结代码后同轮 [workflow 检查](../scripts/check-workflow-contract.py) **15 项**、[HTTP 检查](../scripts/check-http-contract.py) **13 项**通过。共同 workflow 比较实际下一 payload 的原文/反馈顺序、模型和工具次数、候选、工具事实及重开只读；新增持续遗漏耗尽原额度、空正文、先后取证与正常 stop 夹工具场景。HTTP 继续覆盖 SSE、取消及 SIGKILL 恢复。

整体、三语言包及共同 schema 保持初始 **0.1.0**。最新四个分发归档保存于 `dist/sdk/`，其中 **71 个**运行时/构建文件与最终源码逐字节一致。本地打包未发布至 registry。联测后清理 Rust `target/`，释放 **5.0 GiB**，保留锁文件、分发包及全局依赖缓存。验证范围为受控模型/native/MCP 和本地进程恢复，没有扩大真实联调范围。

OpenSpec 归档合并 **2 项新增、1 项修订 requirement**。归档后当前根层/语言层规格 **10/10** strict 校验通过，根目录 **10 项**及语言目录合计 **9 项**归档任务完成检查通过。**189 篇** Markdown 的 **926 个**本地文件链接无缺失；`git diff --check` 和 `check-release.py --tag v0.1.0` 通过，四层均无活动 change。

## Timeline 分支、rewind 与上下文索引（2026-10-27）

[add-timeline-branch-rewind](../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) 及三个原生实现 change 已完成实现、交叉对抗审查、共同验收和归档。interactive/workflow 在同一 JSONL 保存分支，通过安全边界原子切换；新分支等待新输入或显式 workflow continuation。旧输入、工具事实、历史页和 SSE 保留原边界，压缩不改写前驱或原消息；共享索引支持固定范围及稀疏来源读取。

| 实现 | 最终原生回归 | 实际分发包消费 |
|---|---|---|
| TypeScript | `npm test` **242/242**、类型检查通过 | tarball 源码外消费者 **1/1**，包括严格消费者类型、默认无 MCP/按需 MCP、workflow rewind/续行及继承原事实 |
| Python | pytest **209 项**通过 | 实际 sdist→wheel，默认及 MCP extra 均在源码外新 venv 安装；公开分支、旧页、回执重试、重开及原 workflow 流程通过 |
| Rust | 默认 **115 项**／MCP **120 项**（含 3 项 doctest），examples/fmt 通过 | 实际 crate 源码外消费者默认 **3 项**／MCP **4 项**，包括公开 rewind、新后缀、固定旧游标和重开 |

三位 GPT-6.1 Sol agent 分别实现并交叉审查，父代理独立驱动真实服务和复核持久边界。修复了 notes 右边界与重复播放、旧输入及 HTTP 前置 current 授权污染、rewind 目标 read 门、跨 session 点碰撞、损坏 point/回执冷重放、Python 隐式 resume，以及 Rust 等待 future 被丢弃后的原子发布问题。最终实际 HTTP 反例验证旧 prefix 输入/历史/SSE及旧 requestId 重试可读，失权 suffix/current 仍拒绝；详见[审查记录](native-sdk-audit.md#timeline-分支rewind-与上下文索引复核2026-10-27)。

最终同轮 [HTTP](../scripts/check-http-contract.py) **13 组**、[workflow](../scripts/check-workflow-contract.py) **15 组**、[timeline](../scripts/check-timeline-contract.py) **4 组**三语言一致。timeline 覆盖 A3/A4/B4、再次分叉、并发 CAS、原回执、foreign point、旧 SSE/分页、取消及队列收尾、父 checkpoint 与继承事实、滚动压缩后分叉并再次压缩，以及真实 SIGKILL 后恢复。对比实际模型 payload、调用次数和原始内容，未以消息数量替代语义检查。

索引测试另验证原始链展开 oracle、热读/冷重建、共享末块、空分叉、同 root 不同采用状态和失败候选不发布。TypeScript 在 8192 条消息上读取 4 条末页正文且访问少于 25 个索引节点；Python 在 5000 条历史上构造压缩投影最多读 10 条正文、滚动范围选择最多读 6 条；Rust 在 16384 条消息上定位四条尾部或一条稀疏输入均少于 40 个索引节点。具体访问/分配方法见各语言验收文档；这些不是整体提交或冷启动性能承诺。

整体、三语言包和七项共同 schema 保持初始 **0.1.0**。`dist/sdk/` 四个最新分发包的 **76 个**运行时/构建文件与最终源码逐字节一致；未发布到 registry。联测后 `cargo clean` 清理本项目 **4.5 GiB**，保留 Cargo.lock、分发包与全局缓存。旧内部日志不自动迁移，原数据卷离线保留。

归档新增根 capability `timeline-branches`，合并根 **14 项新增、4 项修订** requirement 及三语言原生约束。当前根/语言规格 **11/11** strict 通过；加上三个 active change 共 **14/14** 通过。根 **11 项**、三语言合计 **12 项**历史归档任务检查通过；Luna 只读检查 **231 篇**文档的 **1087 条**本地文件链接无缺失。版本/schema 检查及 `git diff --check` 通过，CI 已接入 timeline 对照，未宣称远端 CI 已运行。

上轮将 [D-J01](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md) 独立拆出，没有在 timeline change 中优化整份候选或完整 Journal 校验；后续实施见下一节。provider/model 身份和 token/cache 统计两个 change 仍只交付设计/spec。验收范围为受控模型/native/MCP、本地故障注入与进程 SIGKILL，没有新增真实 provider、业务 MCP、IAM、Docker 或主机断电验证。

## D-J01：Journal 候选与校验优化（2026-10-27）

先以 `148ac13` 保存模型身份/用量设计、以 `5e979ff` 提交 timeline 实现，再独立处理 D-J01。根 change 及三语言原生 change 已在对抗验证通过后归档，合并四项新增、三项修订 requirement；公开 API、HTTP/SSE、错误、授权、停止与恢复合同保持一致。

| 实现 | 优化与保留成本 | 最终验证 |
|---|---|---|
| TypeScript | 共享 RecordTree 候选，按依赖重查受影响约束；发布后释放旧校验计划。64 轮样本的旧 attempt 更新读取 16 次、正文 0 次；有效/物理依赖边均为 808。cold 仍完整重放。 | 249/249、类型检查；源码外 tarball 1/1，含按需 MCP |
| Python | 共享 treap/root 与有序序列；显式可变引用反查、缺失键依赖和消息归属。1024 消息/请求样本 full 读取 524801 次、无关小写集 2 次；仍验证当前及受影响历史。 | 229 项；实际 sdist→wheel 默认/MCP 源码外消费通过 |
| Rust | 写集检查与风险字段 full 回退；无关更新不复制 timeline 索引。2048 消息样本 full 克隆 34816 次正文、小写集 0 次；主 BTreeMap 及相关索引首写仍 O(N)。 | 默认 122/MCP 127，examples/fmt；crate 源码外消费默认 3/MCP 4 |

上述计数是各语言原生受控样本，规模和工作负载不同，不用于比较语言优劣。方法、热提交和 cold 墙钟分别见 [TypeScript](../typescript/docs/journal-candidate-validation.md)、[Python](../python/docs/journal-candidate-validation.md)、[Rust](../rust/docs/journal-candidate-validation.md)。它们不代表全部提交的复杂度或磁盘吞吐。

三位 GPT-6.1 Sol agent 并行实现并交叉审查，父代理独立复核。修复了缺失键失效、合法空终态在发布后异常、派生分组墓碑、反向失效边积累及旧 head 留存校验计划。完整校验与独立物化/文件重建仍作为 oracle；新旧快照、半行、完整行丢回执、取消/close 与旧引用破坏均有反例，详见[审查记录](native-sdk-audit.md#d-j01候选与校验优化复核2026-10-27)。

共同 HTTP **13**、workflow **15**、timeline **4**、Journal **6** 组全部通过；三语言同轮检查后，TypeScript 最后收紧计划生命周期，又独立复跑四个共同脚本。Journal 检查复用真实服务，完整损坏行在启动拒绝且不派发模型，半行修复保留两个分支及原回执。CI 已加入该脚本，未宣称远端 CI 已运行。

四个最新分发包的 **81 个**运行时/构建文件与最终源码逐字节一致；整体、三语言包与七项 schema 仍为 **0.1.0**，未向 registry 发布。`cargo clean` 清理本项目 **4.7 GiB**，保留锁文件、分发包及全局缓存。

Python 原有同值旧 node 重绑定冻结版本的问题单列 [D-J02](../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md)，本轮只登记，未实施。两项 provider/model 与 token/cache change 同样保持设计状态；未扩大真实 provider、业务 MCP、IAM 或主机断电验收范围。

归档后根与三语言 current specs 及保留的设计 change 共 **14/14** strict 校验通过。Luna 独立核对 **246 篇**文档的 **1096 个**本地文件链接，未发现缺失；四个 D-J01 archive tasks 无未完成项。版本/schema 检查与 `git diff --check` 通过。

## D-J02：旧节点的冻结身份（2026-10-27）

基于 `a650328` 独立处理旧 node 再次写入导致的快照重绑定。[Python](../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 与 [Rust](../rust/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 两个原生 change 已在三语言核对、对抗验证通过后归档，各新增一项 native-runtime requirement。共同功能、接口及冻结语义沿用既有 timeline 合同。

| 实现 | 处理方式 | 最终证据 |
|---|---|---|
| Python | 在完整校验、写集校验及逐批冷重建共用的准备入口拒绝已提交 node，包括同值；生产改动 2 行。 | 修前 8 项红测，新增 23 项、全量 **252 项**通过；实际 sdist→wheel 默认/MCP 源码外消费通过 |
| Rust | 已有 node 不重建 path/resources，保留首次授权参数；不同值仍由原校验拒绝。 | 默认 **124**／MCP **129**，examples/fmt；实际 crate 默认 **3**／MCP **4**消费者通过 |
| TypeScript | 原 head 唯一性规则已在候选派生前拒绝重复身份；只增加验证。 | 热/完整校验及真实冷日志碰撞反例，相关 **53**、全量 **251**、类型检查通过；未重复执行未变运行时产物消费者 |

三位 GPT-6.1 Sol agent 分语言处理，Python、TypeScript 作者分别复核对方及 Rust 修复，父代理检查准备/发布/重放路径。反例比较实际旧 payload、摘要来源、资源参数和 root 身份，覆盖同值/不同值 node、同批新旧事实、失败不发布、半行/完整行丢回执、后继继承、rewind、显式恢复及独立冷重建。共同 HTTP **13**、workflow **15**、timeline **4**、Journal **6** 组三语言一致；详见[审查记录](native-sdk-audit.md#d-j02旧节点的冻结身份复核2026-10-27)。

TypeScript 既有 loop HTTP 测试有一次立即读取到 working 的瞬态失败；独立 **3/3** 和随后未改代码的全量 **251/251** 通过，未修改其等待、未确定根因，也不将其算作本轮修复。复现与日志边界见 [TS 记录](../typescript/docs/timeline-branches.md)。

审查发现的不含旧 node 改写的 Rust [D-J03 摘要记录冻结](../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md)和 Python [D-J04 固定 head 来源定位](../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md)仅登记设计，未实施、未归档。D-J02 关闭的是节点重绑定路径，不表示所有冻结约束已无缺口；provider/model 与 token/cache 两个 change 继续只保留设计。

本轮刷新 Python/Rust 分发包，四个 SDK 归档的 **81 个**运行时/构建文件与最终源码逐字节一致；整体、包及七项 schema 保持 **0.1.0**，未发布到 registry。联测结束后 `cargo clean` 清理项目 **4.5 GiB**，保留锁文件、分发包和全局缓存。验证为受控模型、本地故障与进程 SIGKILL，未扩展真实 provider/IAM/远端业务 MCP 或断电验收。

归档后 current specs 及保留设计共 **15/15** strict 通过。Luna 独立核对 **258 篇**文档的 **1142 个**本地文件目标，未发现缺失；两个 D-J02 archive tasks 均完成，D-J03/D-J04 的实现与验收任务继续待办。版本/schema 与差异格式检查通过。

## D-J03 / D-J04：摘要采用与来源冻结（2026-10-27）

以 `3975c40` 为基线独立实施两项债务。核对确认 Python/Rust 都存在两类问题，因此各语言分别维护 [D-J03](../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) 和 [D-J04](../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 原生 change；四份 change 已分别完成实现、对抗验证、共同核对并归档，各新增一项原生 requirement。共同接口、schema 和冻结合同沿用既有 timeline 规格。

| 实现 | 改动与对抗覆盖 | 最终验证 |
|---|---|---|
| Python | 两阶段摘要全 JSON 冻结；按不可变版本定位输入和调用来源；拒绝 turn alias、已绑定身份改写及缺失 head。覆盖固定 head/no-head、旧 View/Records、候选 head、摘要/附件、同批/兄弟分支及追加失败。 | 新增 **71**、全量 **323**；实际 sdist→wheel 默认/MCP 源码外消费通过 |
| Rust | 摘要首次只允许原样补 replacement；固定已绑定 turn 的输入身份，以前一提交及候选索引核对归属。同值、首次采用、queued 首次绑定、正常 parsed/终态更新仍允许。 | 默认 **127**／MCP **132**，examples/fmt；实际 crate 默认 **3**／MCP **4**消费者通过 |
| TypeScript | 原有不可变快照、摘要冻结与输入归属约束满足同一边界，只补生产 Journal full/hot/cold 验证。 | 相关 **55**、全量 **253**、类型检查通过；未重复执行未变运行时产物消费者 |

三位 GPT-6.1 Sol agent 并行实现与交叉审查，父代理独立复现无 head 的摘要重指和同正文来源 alias。审查修复了 Python 字典比较把数字/布尔值视同值的绕过，并保持工具调用二元组身份的区分能力；没有新增持久账本、来源副本或产品开关。具体原生机制及完整命令见 [Python](../python/docs/validation.md)、[Rust](../rust/docs/development.md) 与 [TS](../typescript/docs/timeline-branches.md)，审查边界见[对抗记录](native-sdk-audit.md#d-j03--d-j04摘要与来源冻结复核2026-10-27)。

原生测试比较实际 payload、来源 requestId/submissionId、原 call/附件引用与旧快照，不以相同正文或消息数量代表冻结。覆盖字段修改/删除、类型变化、同批 alias、无来源、合法首次采用、滚动摘要/分叉、完整坏中间行后还原、半行/完整行丢回执及重复取消/close。独立冷重建按完整批次拒绝损坏，不使用候选缓存充当 oracle。

最终共同 HTTP **13**、workflow **15**、timeline **4**、Journal **8** 组三语言一致，共 **40 项**。Journal 新增两项真实持久反例：将旧 span 重指到另一已保存摘要、同正文但新输入身份复用旧 turn；服务启动均返回 corrupt-session 且不派发模型，半行恢复仍保持旧/新分支及原回执。

刷新 Python/Rust 分发包后，四个 SDK 归档的 **81 个**运行时/构建文件与最终源码逐字节一致；整体、三语言包及七项 schema 仍为 **0.1.0**，未向 registry 发布。共同联测后 `cargo clean` 清理项目 **3.1 GiB**，保留锁文件、分发包及全局缓存。验收为受控模型、本地故障与进程 SIGKILL，没有扩大到真实 provider/IAM/远端业务 MCP 或主机断电。两项 provider/model 与 token/cache change 继续仅保留设计。

归档后 current specs 与两项保留设计共 **13/13** strict 通过。Luna 独立核对 **266 篇**文档的 **1180 个**本地文件目标，未发现缺失；四份 archive tasks 全部完成，语言层无活动 change。版本/schema 检查与差异格式检查通过。


## Provider/model 与 token/cache 统计（2026-10-27）

以 `e27bccc` 为基线，按依赖先实现 [use-provider-model-identity](../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)，再实现 [add-token-cache-statistics](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。根共同合同和三语言各自的两项原生 change 在最终对抗验收后归档；不是将设计任务追认为实现证据。

| 实现 | 原生机制与边界 | 最终验证 |
|---|---|---|
| TypeScript | providers/完整字符串 model；原 request 冻结；写集派生共享物理事实索引，与 Journal State 一起发布；Promise 授权前固定快照。 | **270/270**、类型检查；实际 tarball 源码外默认/MCP 消费 **1/1** |
| Python | 单 asyncio 所有权；完整物理 Records 快照；复用 treap 请求引用索引；线程追加完成与事件循环发布保持原边界。 | **369/369**、generation 示例；实际 sdist→wheel 源码外默认/MCP 消费均通过 |
| Rust | 复用 Attempt 与 Records/Arc；checked_add 及安全整数；完整原请求身份校验，不忽略尚无 attempt 的损坏请求。 | 默认 **142** / MCP **147**（均含 3 doctest）、examples/fmt；实际 crate 源码外默认 **3** / MCP **4** 消费通过 |

三语言统一使用 providerId/modelId 选择、授权和统计，wireModelId 只控制传输。最终值逐字段确认，累计快照按字段覆盖；无值确认、未知字段、最终冲突和非法整数整批拒绝。模型、owner、purpose 与 summaryFor 随请求冻结。缓存分项不重复加到总量，命中率同时返回实际样本和覆盖率；未知缓存与明确零保持区别。

三位 GPT-6.1 Sol agent 按语言实现并交叉审查，父级独立核对协议依据、原请求归属与共同结果。补齐了缺 requestRef、新旧确认冲突、仅确认无 usage、provider 前缀不符、撤权/close 交付竞争和损坏协议帧计量差异等反例。真实 loop 两轮同名调查、摘要归属、重试与取消、丢回执、半行及冻结旧分支均有原生验证；详见[审查记录](native-sdk-audit.md#providermodel-与-tokencache-复核2026-10-27)。

最终同一隔离源码下，HTTP **15**、workflow **15**、timeline **4**、Journal **8**、新模型/用量 **23** 组共同对照全部通过，共 **65 项**。新 fixture 比较完整公开 totals/byModel/byPurpose、授权 key、wire 名、原输入范围、无目录冷打开与原文件字节不变。真实 HTTP/SIGKILL 对照新增恢复后未知 attempt；timeline 另检查 rewind 保留全物理分支消耗、workflow 继承不重复记账、滚动摘要和 overflow 后未知计量。65 项属于受控模型/本地服务，不是新增真实 provider、IAM、远端业务 MCP 或断电证据。

原目录在收尾时被另一任务并行写入 delegation，因此将本次交付隔离到 `codex/model-identity-usage` 工作树，剥离该功能后重新完成三语言回归、消费及共同对照。原目录的并行代码、演示文档和用户改动均未纳入本次提交。

整体、三语言包与九项共同 schema 保持首次正式发布前的 **0.1.0**。旧 endpoint 配置及 usageFinal 日志离线保留，切换到 providers、完整 key 和 finalFields 后使用新数据目录，不自动迁移或猜测身份。KV cache 指供应商报告的缓存 token；费用、物理显存、跨 session report 与新模型协议未进入本次交付。实际包保留在隔离树的 dist/sdk，未发布到 registry；四个分发包的 86 个运行时/构建文件与最终源码逐字节一致；归档后的规格、链接与磁盘清理结果见本节收尾。

归档后 current specs **13/13** strict 通过，八份 tasks 均完成且无活动 change。Luna 只读核对归档、schema 与本地链接；292 篇 Markdown 无缺失文件目标，九项 schema 与三语言 manifest/锁文件保持 0.1.0 映射一致，`git diff --check` 通过。最终 `cargo clean` 仅清理隔离树 target，释放 **3.9 GiB**，保留锁文件、四个分发包及全局缓存；原目录的并行 target 未动。


## main：模型用量与委派集成（2026-10-27）

原目录待提交的任务文件先保存为 `ef00e789`（`codex/delegation-integration-snapshot`），main 快进合入 `b99968f`，再从共同基线 `e27bccc` 合并 delegation。保留双方原验收记录，未把并行工作中的早期 model/usage 副本覆盖到已验收实现；内部源引用、请求必需身份、provider 前缀、逐字段最终值及只读快照约束仍在。

[本轮 change](../openspec/changes/archive/2026-10-27-integrate-delegation-usage/proposal.md) 明确了组合行为：ask 用目标模型、按发送方计量；输入包含原 submission 的 child turn；workflow/loop 公开根调查统计监督子树，内部 child key 或生命周期 ID 不能作为统计别名。修复 Python rewind 到初始点时父项没有 turn 导致的损坏误报。三语言分别核对后续输入、冻结旧 child、summary/ask、scope 404、撤权与冷打开；没有增加持久累计账本或新查询维度。

| 实现 | 最终回归 | 分发产物消费 |
|---|---|---|
| TypeScript | **284/284**、类型检查 | 实际 tarball **1/1**，含默认无 MCP、显式 MCP及委派用量 |
| Python | **387/387** | 实际 sdist→wheel 默认/MCP 均通过，含新版公开 runner |
| Rust | 默认 **156** / MCP **161**，examples/fmt | 实际 crate 源码外默认 **4** / MCP **5** 通过 |

父级用最终三语言二进制及源码独立运行 HTTP **15**、workflow **15**、timeline **4**、Journal **8**、model-usage **23**，以及新增两种模式的 delegation/usage 对照，共 **67** 项。新 runner 给每次真实调用报告 7/3/2 最终计量，核对同 wire 两个 selected key、child 两次加 ask 一次的 worker 计量、ask 用途、父树和输入总量、缓存比例、无目录冷开及文件字节不变；父 observe 调度次数由实际调用数核对，不伪设固定模型次数。

原用户演示文档、图片删除、docs.zip 与 .playwright 等 **46 条路径**逐一按 SHA256/缺失状态复核保持原样，不纳入本次提交。所有包/schema 保持初始 **0.1.0**，共同 schema 合计十项。验证为受控模型/本地故障及实际包消费，不新增真实 provider/IAM/远端业务 MCP/断电证据。父子权限、IDLE 唤醒与取消/恢复的另一轮已授权独立审计由并行任务接续，独立问题不混入本次合并提交；Rust target 留给该任务复测并最终清理。

本轮收尾：四个实际分发包的 **89 个**运行时/构建文件与最终源码逐字节一致；归档后 current specs **14/14** strict、十项 schema/包锁映射、本地文档链接及 diff 检查通过。新的集成 change 按实际验收归档，历史 model/usage 八份归档及 delegation 归档均保留。

## 委派权限、IDLE 与取消恢复复审（2026-10-27）

[本轮审计](../openspec/changes/archive/2026-10-27-harden-conversation-delegation/proposal.md)在集成提交后独立进行，先更新根合同，再同步三语言。修复创建 material 丢失工具来源、异步授权后仍接纳 send、ask 被目标后续证据污染、Python 消费未经本次授权的新消息，以及 Python/Rust 将未读取的父/兄弟证据带入子项执行授权的问题。材料来源随现有 conversation 冻结，系统副作用提交前重验工具授权；生命周期摘要与 send 不要求读取目标历史。

三语言统一闭合快照来源、接收模型的当前读取权限、观测 reason 与原 turn 期限。Python 父级收尾等待 child job 清理；局部取消同时终结所属未完成 request，保留已保存结果。确定性测试验证监听登记前后完成、低权限向父级汇报、真实兄弟及上一 submission 的控制拒绝、出生上限与来源恢复、撤权时不投递、取消后重开不重新采用或采样已完成子项。既有单许可、迟到非合作工具、局部失败与显式恢复测试继续通过。

| 实现 | 全量回归 | 实际源码外包消费 |
|---|---|---|
| TypeScript | **296/296**，其中新增审计 **12** 项 | npm tarball **1/1**，默认无 MCP 与显式 MCP |
| Python | **393/393**，委派专项 **22** 项 | sdist→wheel 默认及 MCP 均通过 |
| Rust | 默认 **159/159**，MCP **164/164**，委派专项 **16** 项 | crate consumer 默认 **4/4**，MCP **5/5** |

根共同对照 **69** 组全部通过：HTTP/SSE/取消/SIGKILL **15**、workflow **15**、timeline **4**、Journal 恢复/损坏 **8**、model/usage **23**、delegation **4**。新增的 workflow/interactive audit runner 通过公开 SDK 证明空观测的 snapshot/completed、窄创建明确拒绝且无子采样、宽子项 send 接纳和独立 ask；原两个并行委派/用量场景继续通过。语言内部记录形状未要求相同。

审计 change 已归档；根与三语言 current specs、初始 0.1.0 的十项 schema/包锁映射及差异检查通过。本轮为受控协议与故障测试、真实本地包消费，没有新增真实 provider/IAM/远端业务 MCP 联调。最后清理本项目 Rust target，保留 Cargo.lock 与全局缓存；用户演示文档、图片删除、docs.zip 和 .playwright-mcp 等无关改动未纳入提交。
