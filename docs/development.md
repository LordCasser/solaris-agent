# 开发与验收入口

三种 SDK 独立构建和部署，共同实现根 [OpenSpec](../openspec/README.md)。选择一种语言后，按其原生实现规格和开发指南装配服务；不要求安装另外两种语言的运行时。

| 语言 | 实现设计 | 安装、运行、测试与部署 |
|---|---|---|
| TypeScript | [原生规格](../typescript/openspec/README.md) · [架构](../typescript/docs/architecture.md) | [开发指南](../typescript/docs/development.md) |
| Rust | [原生规格](../rust/openspec/README.md) · [架构](../rust/docs/architecture.md) | [开发指南](../rust/docs/development.md) |
| Python | [原生规格](../python/openspec/README.md) · [架构](../python/docs/architecture.md) | [开发指南](../python/docs/development.md) |

## 当前范围

四类 channel、固定 workflow/native/MCP 工具、阻塞压缩、interactive 多轮与 timeline rewind 均已在三语言实现。受监督委派、同树等待/防环、ask/send、有限配置选择和原输入共享额度已交付。用户工具通过全局 registeredTools 注册，channel.tools 省略为空上限，conversation.tools 省略继承 channel；workflow 使用 configurations，不再有独立 role/modelTools。

生命周期包含 create/open 分工、显式 recover/resume、interactive 安全边界 rebind、metadata/list/delete和卷锁。公开只读能力包括原输入 progress、messages、activity/tool/reasoning SSE、response/context 和 session usage。已确认审查缺陷及逐项证据见[矩阵顶部](implementation-matrix.md)，历史通过记录保留原验收范围。

尚未交付的能力包括动态调查组合、steer/interrupt、手动/提前压缩、权限模型分类、工具批次并行、load_skill/preloadSkills、通用hook、额外内置模型协议、跨session report和feedback。没有字段或路由就不能按目标设计填写配置；业务/生产IAM等确认项见[PRD](prd/delivery-plan.md)。

## 共同部署边界

可写卷由一个 server 生命周期持有 OS 级独占锁，打开任何 Journal 前获取；第二进程明确拒绝，不能使用多个 worker 同时写同卷。具体锁实现、运行时要求和平台验证见语言文档；三语言不承诺互开同一数据卷，也不提供分布式调度。

HTTP 连接、观察或等待退出不取消业务；关闭保留检查点，宿主显式恢复。recover 固定原对象快照，不接管同ID重建的新对象；GET/open不创建缺失会话或启动执行。忙碌删除拒绝，接受后旧对象的句柄永久失效。

模型、工具与认证由可信部署代码装配。BYOK在调用时解析，不保存secret；示例身份不是生产IAM。当前源码、故障测试、本机HTTP/SIGKILL、真实包消费与外部联调分别记录，不从本机通过推导断电零丢失或生产服务可用性。

## SDK 包消费与发布检查

业务项目通过公开包入口装配 SDK，自己的 channel、工具和授权代码随应用维护。下游不依赖源码相对路径或继承 runtime；正式发布后升级依赖和锁文件、验证业务，再重新部署。一个数据卷仍只交给一个进程，旧工作按实现摘要及原恢复条件处理，更新包不自动迁移执行中的工作。

当前处于首次正式发布前，整体、三语言包与已登记 schema 均为 `0.1.0`。本地测试包和 CI artifacts 是消费验证产物，不构成正式发布或触发版本递增。完整政策和映射在[根 README](../README.md#版本与兼容性)。

完成各语言开发依赖安装后，从根目录执行版本检查及包消费验证：

```sh
python/.venv/bin/python scripts/check-release.py
npm --prefix typescript run test:package
python/.venv/bin/python python/scripts/check-package.py
python/.venv/bin/python python/scripts/check-package.py --mcp
python/.venv/bin/python rust/scripts/check-package.py
```

TypeScript 在临时消费者安装 npm tarball，验证默认无 MCP、类型边界、generation 与 workflow/native tool、已保存结果重开及原 ID 去重。Python 在临时独立 venv 安装 wheel；Rust 解包实际 crate，由独立消费者依赖解包后的包，不依赖仓库路径。语言内部测试仍可访问实现用于故障注入，不能因此扩大公共入口。各语言开发指南记录实际验证范围。

[版本检查脚本](../scripts/check-release.py)核对三语言 manifest/锁文件、README 整体与包版本映射及已登记 schema 的 spec 声明；可加 `--tag v0.1.0` 核对拟用 tag，不会创建 tag 或发布。共同 schema 未改变时可继续使用原版本，不能把包版本自动当作 schema 版本。

[CI](../.github/workflows/sdk.yml)在 push、PR 或手动触发时运行语言回归、规格检查、包消费及共同 HTTP、workflow、timeline、Journal、模型用量、委派、等待、配置、卷锁、rebind、activity、reasoning、context、metadata/delete、大正文及工具参数对照；成功后生成 npm tarball、wheel/sdist 和 crate 验证产物。CI 只上传构建 artifact，不向 registry 发布。正式发布前需要明确目标 registry、包名权限及许可证，发布不可变版本后再在 README 记录对应 tag 与合同；不以本地验证冒充外部发布完成。

本地生成验证产物的标准命令：

```sh
mkdir -p dist/sdk
npm pack ./typescript --pack-destination dist/sdk
python/.venv/bin/python -m build python --outdir dist/sdk
cargo package --manifest-path rust/Cargo.toml --locked --allow-dirty
cp rust/target/package/solaris-agent-*.crate dist/sdk/
```

`--allow-dirty` 用于尚未提交的本地验证；正式发布应从经过验收的提交构建。Rust 验证完成并保留所需 crate 后，执行 `cargo clean --manifest-path rust/Cargo.toml` 清理本项目编译残留，保留锁文件和全局依赖缓存。

## 修改与验证

共同功能先更新根 spec，再分别实现和验证三种语言。语言内部调整只维护本语言 spec/docs，但仍须满足根合同。根 change 记录逐语言验收结果并链接本地证据，不能用一个实现通过来替代另外两个。

对抗性验证至少覆盖：持久接纳和原 ID 去重、当前授权、停止与成功的提交顺序、冻结请求及原期限恢复、工具配对与结果未知、明确恢复和观察的只读性。锁、队列、任务取消与文件写入的具体测试安排由语言层说明。

受控测试、真实 provider/MCP 联调、Docker 和 IAM 验收分别记录。现有真实 BYOK 证据仅覆盖 TypeScript 的限定 BigModel endpoint，原始过程保存在 [TypeScript 开发记录](../typescript/docs/development.md)。此前文档整理没有重新执行运行时测试；后续语言实现调整和五项架构债务的受控验收见[实现矩阵](implementation-matrix.md#五项架构债务处理2026-10-26)，各轮证据分别记录。

## 同一 HTTP 合同的三语言检查

[check-http-contract.py](../scripts/check-http-contract.py) 使用标准库启动三个语言现有的 `text` 示例服务和本地模型 fixture。先按各语言开发指南完成依赖安装、TypeScript 构建及 Rust server 示例构建，再从仓库根目录运行：

```sh
python3 scripts/check-http-contract.py
```

也可在命令后指定 `typescript`、`rust` 或 `python` 单独定位失败。脚本检查公开状态码与错误、接纳回执和原 ID 去重、generation 不交付正文增量、观察断开不取消业务、取消与成功先后，以及 SIGKILL 后的已完成结果和冻结请求恢复。最后比较各实现的稳定公开结果及模型调用次数。

fixture 只使用临时数据卷、测试凭证和本地 HTTP；退出清理子进程及数据。它验证 generation 的共同 HTTP 边界，不替代各语言的 workflow、interactive、loop、MCP、授权竞争和日志故障测试，也不代表真实 provider 或主机断电验收。

## 同一 Workflow 合同的三语言检查

[check-workflow-contract.py](../scripts/check-workflow-contract.py) 将[同一组受控模型响应](../scripts/workflow-contract-cases.json)分别交给三个只使用公开 SDK 的适配程序，比较 end 完成、工具事实和重开只读行为。当前 15 个场景包含取证前后遗漏 end、连续/空正文纠正、原调用额度耗尽及畸形停止；适配器还从实际模型 payload 取得原回答与运行时反馈的顺序，不用 fixture 的期望值构造结果。构建 TypeScript 及 Rust 对照示例后执行：

```sh
npm --prefix typescript run build
cargo build --manifest-path rust/Cargo.toml --locked --example workflow_contract
python3 scripts/check-workflow-contract.py
```

场景还覆盖直接 end、明确工具错误、外部结果未知、参数纠正、混合及多个 end、缺少 schema 和 end 授权拒绝。比较结果状态、结构化候选、调用来源、工具事实原因、模型/工具次数，以及关闭重开后读取原提交边界不触发执行。SDK 类型、内部标识及日志提交粒度不要求相同。

该对照使用受控协议；各语言测试另覆盖可选 MCP 传输、取消与撤权竞争、提交中断、分页和大值。源码目录外的实际分发包消费仍独立执行，不由这个检查替代。

## 同一 Timeline 合同的三语言检查

[check-timeline-contract.py](../scripts/check-timeline-contract.py) 通过三个公开 HTTP 适配器运行同一组 interactive/workflow 操作；[fixture 约定](../scripts/timeline-contract-fixture.md) 只装配公开 SDK，不另存分支状态。先构建再运行：

```sh
npm --prefix typescript run build
cargo build --manifest-path rust/Cargo.toml --locked --example timeline_contract_server
python3 scripts/check-timeline-contract.py
```

四组场景覆盖共享前缀与二次分叉、同 head 不同 branch 的 CAS、并发 rewind、跨 session 点拒绝、原 operationId 回执、旧分页/SSE、取消与队列收尾、workflow 父检查点及显式续行、滚动压缩后分叉再压缩，以及真实 SIGKILL 后重建。检查实际模型 payload、原输入与结果、工具事实名称和调用次数，不只比较页面消息数量。可用 `--case interactive|cancellation|workflow|compaction` 单独定位。

该脚本使用本地受控模型协议与实际服务进程；压缩通过受控 provider overflow 触发现有路径。授权等待、存储故障、索引访问与分配计数仍由原生测试验证。它不代表真实 provider、业务 MCP、IAM 或主机断电验收。

## Journal 优化与恢复对照

[check-journal-contract.py](../scripts/check-journal-contract.py) 复用 timeline 的公开 HTTP 适配器，构建连续压缩、rewind 和新分支的真实日志，再分别注入冻结请求改写、中间消息改写后在尾部还原、伪造安全点、错误 rewind 来源及缺失原消息。D-J03/D-J04 另加入已采用摘要改指另一已保存摘要、同正文但不同输入身份复用 turn 两个反例。每种损坏都必须在启动时返回 `corrupt-session`，且不能发起模型调用。最后追加未完成尾行，验证修复后旧分支、新分支、原回执及日志字节保持一致，共八组。

```sh
python3 scripts/check-journal-contract.py
```

构建要求同上，可在命令后指定语言。内部 JSONL 编码只在 fixture 中适配，不是跨语言共享格式。热写集与完整校验的逐批差分、失败候选不发布、旧快照、取消和资源所有权由各语言原生测试验证；成本测量分别见 [TypeScript](../typescript/docs/journal-candidate-validation.md)、[Python](../python/docs/journal-candidate-validation.md) 和 [Rust](../rust/docs/journal-candidate-validation.md)。

## 模型身份与用量对照

[check-model-usage-contract.py](../scripts/check-model-usage-contract.py) 通过公开 SDK、HTTP 和真实 JSONL 对比 23 组模型身份与数值案例；输入、输出和验收边界见 [fixture 约定](../scripts/model-usage-contract-fixture.md)。

```sh
npm --prefix typescript run build
cargo build --manifest-path rust/Cargo.toml --locked --example model_usage_contract
python3 scripts/check-model-usage-contract.py
```

脚本核对同 wire 的不同目录 key、授权身份、逐字段确认、未知与明确零、累计修正、非法更新原子拒绝、缓存分母/覆盖、安全整数与 UTF-8 排序；查询及无目录冷打开不能改变原文件或派发模型。HTTP/timeline 共同对照另核对重启后的未知 attempt、rewind 全分支统计及摘要归属；原生测试承担 loop、并发授权、关闭和写入故障验证。


## 委派与用量集成对照

构建 Rust 的 `delegation_contract` example 后运行 `python3 scripts/check-delegation-contract.py`。可指定语言单独定位；两种模式分别核对父子并行、ask/代数边界，以及 provider/model、7/3/2 最终计量、父输入/根调查子树、用途与缓存覆盖、无目录冷读取和日志不变。统计原语与旧 65 项共同检查分别保留，不把调度时序当成固定 parent 采样次数。该步骤已接入 CI。

## 会话配置共同检查

[check-configuration-contract.py](../scripts/check-configuration-contract.py) 对照公开选项脱敏、非法更新原子拒绝、排队输入采用原选择、后续输入采用新选择，以及重开只读。另用并行子项竞争模型额度、子项工具超额的场景验证整棵输入树共享预算与恢复结果。先构建 TypeScript 及 Rust 的 `configuration_contract` example，再执行：

```sh
python3 scripts/check-configuration-contract.py
```

[fixture 约定](../scripts/configuration-contract-fixture.md) 固定共同输出；各语言的 tarball、wheel、crate 消费检查也在源码目录外运行该公开 SDK 适配程序。默认及可选 MCP 依赖分别验证，受控协议结果不代表真实 provider 联调。

## SDK 更新的共同回归

现有CI还执行 storage-ownership、rebind、activity、reasoning、context、session-management、conversation-wait、large-response 和 tool-arguments 对照，均由根 scripts/check-*-contract.py 驱动各语言公开宿主。新增宿主工具只用于受控夹具，不是产品默认工具。全部16组为152项结果，历史完整验收和本轮针对性复核分别记录于实现矩阵，不将文档检查记作运行测试。

大正文和大参数用真实本机SSE核对原wire上限、冻结payload、cold read与恢复；Journal单批仍限1MiB。工具值通过公开facts/value权限与分片读取，不让应用读取私有日志字段作为API。Rust验证后保留需要的crate，再cargo clean；锁文件、分发产物和全局依赖缓存保留。
