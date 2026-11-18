# Solaris Agent

面向自有云服务器的 agent SDK monorepo。开发者在对应语言内装配 channel、模型、工具和认证授权，再部署自己的服务。三种原生实现遵循根 [OpenSpec](openspec/README.md) 的共同功能与接口合同，内部架构按本语言设计。

| 目录 | 内容 |
|---|---|
| [typescript/](typescript/) | TypeScript 原生 SDK、模块说明与测试 |
| [rust/](rust/) | Rust crate、模块说明与异步运行时 |
| [python/](python/) | Python package、模块说明与异步运行时 |
| [openspec/](openspec/) | 三语言共同的功能、HTTP 接口与执行语义 |
| [docs/](docs/) | 共同架构、产品范围、跨语言验收与研究依据 |

## 版本与兼容性

当前整体版本为 **`0.2.0`**，TypeScript、Python、Rust 包版本均为 `0.2.0`。`0.1.0` 是首个正式发布版本；`0.2.0` 在其上交付直接请求同 key 在途唯一与 workflow 期限声明两项公开能力，未改变任何共同数据契约（全部 schema 维持 `0.1.0`）。registry 上传和 tag 推送由发布操作单独执行。

`0.1.0` 基线之后的修改不再归入该版本。正式发布时三语言包统一递增；共同 schema 仅在结构或语义变化时独立递增。已发布版本及其 schema 定义不得原地修改。

| 整体版本 | TypeScript 包 | Python 包 | Rust crate | 状态 |
|---|---|---|---|---|
| `0.2.0` | `0.2.0` | `0.2.0` | `0.2.0` | 第二次正式发布：request 同 key 在途唯一、workflow 期限声明；`workflow-channel` 与 `session-configuration` schema 升 `0.2.0`，其余维持 `0.1.0` |
| `0.1.0` | `0.1.0` | `0.1.0` | `0.1.0` | 首个正式发布版本（tag `v0.1.0`，本地基线） |

- **`0.x.x` 快速开发期**：允许明确声明破坏性更新，不要求后向兼容。发布时按 SemVer 递增：兼容修复或内部调整递增 patch，新公开能力或破坏性变化递增 minor。变更说明须列出受影响的公开 API、共同 schema、执行语义或持久数据，以及下游需要采取的升级动作；不为旧版本预建兼容层。
- **从 `1.0.0` 起**：必须评估并维护兼容性，同一大版本内默认保持兼容，常规破坏性更新尽量延期到下一个大版本边界。确实无法延期时，须明确说明原因、影响、升级路径和兼容性验证，不能以小版本更新隐藏破坏性变化。
- **统一发包**：正式发布时整体版本与三个语言包版本同步递增；未发布的单语言改动不单独改版本，随下一次正式发布一起递增。schema 版本按共同合同变化独立判断。

共同数据契约各自使用独立的 schema 版本，标注在对应根 spec 中。下表是 `0.2.0` 发布的当前快照（`0.1.0` 基线的历史映射见 [CHANGELOG](CHANGELOG.md) 与[发布流程](docs/release.md)）。同一整体版本可包含多个不同版本的 schema。

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.2.0` | `session-service` | `0.1.0` | [session、输入、观察与结构化错误的共同数据及语义](openspec/specs/session-service/spec.md) |
| `0.2.0` | `session-configuration` | `0.2.0` | [有限配置选项、skills 目录选择、输入冻结与共享执行预算](openspec/specs/session-configuration/spec.md)；`0.2.0` 起向声明了期限的 workflow 开放 `limits.timeoutMs` |
| `0.2.0` | `generation-channel` | `0.1.0` | [generation channel 的共同定义、输入输出约束](openspec/specs/generation-channel/spec.md) |
| `0.2.0` | `workflow-channel` | `0.2.0` | [workflow 定义、必备 end、工具事实读取、检查点与进度](openspec/specs/workflow-channel/spec.md)；`0.2.0` 增直接请求同 key 在途唯一与 workflow 期限声明 |
| `0.2.0` | `interactive-channel` | `0.1.0` | [interactive channel 的共同定义、消息历史与正文事件](openspec/specs/interactive-channel/spec.md) |
| `0.2.0` | `loop-channel` | `0.1.0` | [loop channel 的共同定义、调度视图与轮次输入](openspec/specs/loop-channel/spec.md) |
| `0.2.0` | `tool-conversations` | `0.1.0` | [本机/MCP 工具定义、结构化执行事实与结果配对](openspec/specs/tool-conversations/spec.md) |
| `0.2.0` | `timeline-branches` | `0.1.0` | [同文件分支、安全点、rewind、固定历史与显式续行](openspec/specs/timeline-branches/spec.md) |
| `0.2.0` | `model-catalog` | `0.1.0` | [provider/model 唯一身份、wire 映射、冻结请求与授权](openspec/specs/model-catalog/spec.md) |
| `0.2.0` | `usage-statistics` | `0.1.0` | [逐字段确认、token 与缓存覆盖、session 只读统计](openspec/specs/usage-statistics/spec.md) |
| `0.2.0` | `conversation-delegation` | `0.1.0` | [父子并行、事件驱动观测、局部取消、ask/send 与权限及代数边界](openspec/specs/conversation-delegation/spec.md) |

schema 版本的边界：

- 目前由规格和本表声明，不新增 HTTP/SSE 的 `schemaVersion` 字段，也不声明已提供独立的 JSON Schema 文件。
- 它标识共同数据结构及其语义，不统一三种语言的类、函数或内部记录编码。
- `channel.version` 与响应中的 `contentVersion` 是应用内容配置版本，JSONL 的 `version` 是语言内部记录格式，`implementationHash` 是执行代码依赖标识，均不能代替 schema 版本。

自 `0.1.0` 发布基线起，整体版本、语言包版本与 schema 版本分别管理：

- 只修复语言内部实现且合同不变时，schema 不升版；三个语言包随下一次正式发布统一递增 patch。
- 共同结构或语义变化时更新受影响的 schema；`0.x` schema 发生破坏性变化时递增次版本。
- 从整体 `1.0.0` 起，纳入稳定承诺的 schema 使用 `1.0.0` 或更高版本，兼容新增递增次版本，不兼容变化递增主版本，并遵守整体版本的兼容性约束。
- 发布时追加整体版本、三语言包版本及 schema 的明确映射，保留旧发布记录，历史合同链接到对应发布 tag，不通过版本号相等推断对应关系。完整规则见[共同 SDK 规格](openspec/specs/multilanguage-sdk/spec.md)，操作步骤见[发布流程](docs/release.md)。

兼容性承诺不绕过当前授权、冻结请求或实现依赖检查；现阶段代码升级仍遵循[既有工作处理与恢复规则](docs/design/runtime/04-storage.md#45-恢复过程)。

## 作为核心 SDK 使用

业务项目独立管理 channel、提示词、输入输出校验、工具、IAM 和部署，通过所选语言的公开包入口装配核心。SDK 负责持久接纳、调度、上下文、观察、停止与恢复。

- 业务项目不复制 runtime 源码，也不依赖内部日志、队列或记录类型。
- 核心更新通过更新包版本、锁文件及重新部署采用。

### 委派

workflow 与 interactive 共用父子 conversation 委派；loop 的委派支持范围见各语言 README。

- channel 配置 `delegation.targets`、`maxGeneration` 和 `maxChildren`。
- 父级使用 create/observe/cancel 管理并行子项，以 ask/send 问询或补充材料。
- `observe(wait=true)` 挂起原工具调用，等待期间不采样。
- 子项代数、工具面和停止级联由 SDK 管理。

### 配置、注册与入口

[有限配置与 skills 共同合同](openspec/specs/session-configuration/spec.md)描述公开选择与冻结规则。该目标合同中的 HTTP `/configuration`、skills 选择和原输入树共享预算不能据此视为重写原生包已提供；当前声明与额度以语言公开 API 为准。

当前公开入口：

- TypeScript 通过 `createAgentServer` 创建服务，`AgentServer`、`Session`、`Submission` 为类型入口。
- Python 运行态属性使用私有约定。
- Rust 从 crate 根导入支持的类型和函数，`journal`、`history` 等内部模块不公开。
- 具体安装和装配示例见 [TypeScript](typescript/README.md)、[Python](python/README.md)、[Rust](rust/README.md)。

工具注册：

- 用户工具通过全局 `registeredTools`（Python/Rust 采用惯用拼写）注册。
- 各 channel 或 workflow 配置声明自己使用的工具名单，系统工具按场景注入。
- workflow 的具名配置使用 `configurations`，不提供独立 role 或 `modelTools`。
- MCP 适配与按 conversation 动态选择属于共同目标中的独立能力，不由当前注册表推断已实现；当前 SDK 状态见[实施与验收矩阵](docs/implementation-matrix.md)。

### workflow 的 end

- workflow 调查配置需定义结束候选 schema；SDK 自动提供本机 `end` 工具及 system prompt 完成约束。
- 有效 end 保存证据和成功回执后交付结构化候选，不额外采样结束语。
- 父流程通过公开 SDK 读取所属调查的工具事实，再决定业务校验和阶段推进。
- 本机业务工具不依赖 MCP；可选 MCP 适配沿用同一执行合同。
- 无工具直接请求、generation 和 interactive 保持各自完成方式。

调查正常输出文本但漏调 end 时：

- SDK 保存原回答并追加固定运行时反馈，在原调查、期限和模型调用额度内继续纠正。
- 持续遗漏仍会耗尽原预算。
- 已有工具结果不会因纠正或进程恢复而重新执行，已提交终态不会被复活。

### timeline、压缩与队列

- interactive/workflow 的 timeline 在同一 session 文件保留冻结分支，新分支共享安全截点历史。
- rewind 只准备状态，interactive 随后接纳新输入，workflow 走显式 continuation。
- SDK 的新接纳和取消可显式指定 branchId，省略时捕获 current 并在最终提交前复核。
- 旧 requestId 返回原输入，消息页使用固定 branch/head/物理上界的不透明游标。
- S3 已完成三语言的当前分支视图、控制与目标材料授权，整体复验、分发消费及 Opus/Qwen/DeepSeek 独立审查均已通过，证据与覆盖边界见[验收矩阵](docs/implementation-matrix.md)。
- S4 已完成三语言闭合 step 的阻塞压缩及冻结来源链：同一running调查里的早先工具轮可被摘要，公开历史与旧请求保留原文；三语言全量、实际wheel/tarball/crate源码外消费及独立审查均已通过，范围与未交付项见同一矩阵。
- 现有内部日志不作自动迁移，旧数据卷离线保留。

interactive 队列：

- 可用 `limits.maxQueuedInputs` 限制尚未纳入 turn 的输入数量，省略时不限。
- 满队列普通接纳或 preserve 打断返回 `queue-full/429`，discard 打断可在同批释放旧队列后接纳新输入。
- 三语言的 requestId 与 rewind operationId 均保留完整的 1–128 字符公开身份范围，内部记录前缀不消耗该额度。

### 生命周期、读取与授权

当前原生生命周期包括创建或惰性冷开、显式 recover、持久停止、会话关闭和数据卷独占锁。

- 三语言已接公开消息、usage、activity、工具事实页、完整工具值分片、输入查询与业务进度、原请求 context/response 及完整有序 blocks；这些读取固定原提交边界并复核当前权限。
- 三语言已交付 session/conversation 活动观察（含工具 metadata 事件）、原 input 状态/progress/result 与主 turn 消息观察，以及真实预览（delta 流、partials 保留窗口与逐项原材料授权）。
- 观察为有界通知（32 条/1MiB）且不改变已提交业务。
- 三语言全量、源码外分发消费与交叉独立复核已通过，证据见[矩阵](docs/implementation-matrix.md)；HTTP/SSE 适配仍由宿主负责。

F12 已完成授权动作面与恢复三分流：

- 宿主授权动作词汇表固化为 `{create, submit, read, execute, cancel, rewind}` 并登记根合同。
- 新输入接纳（含 steer、continuation 与忙时打断）过 `submit` 三态门，`whenIdle` 入口检查读取权。
- `recover` 在已保存决定收尾后仅由 `execute` 门裁决续行，模型派发前对同一冻结历史复核材料当前读取权。
- 工具参数与大证据使用不可变附件引用，授权复核使用原 prepared 快照；逐项证据与当前边界见[矩阵](docs/implementation-matrix.md)。

### S6、S5 与 S7

S6 已完成三语言普通工具批的显式有界并行：

- interactive、workflow 和 loop 的宿主声明 `limits.maxConcurrentTools`（Rust 为 `max_concurrent_tools`），省略为1，随原 session 快照固定。
- 普通工具按固定组重叠外部等待，系统调用仍为串行边界，回执保持模型原序。
- 授权未知、提交拒绝、取消、关闭、原期限与显式恢复已通过真实入口验收；全量、实际包消费和独立审查记录见[实施矩阵](docs/implementation-matrix.md)。

S5 已完成三语言 steer：原 submit 接纳、主 step 纳入同一 turn、共享结果及未纳入项的终态 fallback；全量、实际分发消费和独立审查已通过。

S7 已完成三语言同一 advance 的原生异步调查组合：

- 不同 key 独立重叠、最新 checkpoint 按 key 合并，同 key 在途唯一，save/finish 最终复核。
- 退出先撤销原 invocation 及创建链后代资格，停止结算全部原 pending attempts，恢复额度沿原身份累计。
- 最终全量、源码外实际分发消费与独立审查记录见同一矩阵。

尚未交付，以及已经交付的相邻项：

- 手动或提前压缩、权限模型分类、load_skill/preloadSkills、额外内置协议、通用 hook、跨 session report 和 feedback 尚未交付。
- 事务化 interruptAndSend 已在 S2 实现，S3 为其补充分支绑定。
- [服务 API](docs/design/service/02-api.md)记录应用适配层的共同目标。

本地验证使用 npm tarball、Python wheel/sdist 与 Rust crate。[SDK 验证与打包流程](docs/development.md#sdk-包消费与发布检查)说明独立安装、版本/schema 检查和 CI 产物。许可证固定为 Proprietary / All rights reserved；registry 地址、访问权限和 tag 由[发布流程](docs/release.md)单独执行，本地打包不构成 registry 发布。

## 许可证与分发

本项目及其三个语言包采用 **Proprietary / All rights reserved**，完整条款见 [LICENSE](LICENSE)。未经版权持有人书面许可，不得使用、复制、修改、发布或分发；授权交付须附带单独的书面许可协议。

因此三个包只适用于私有 registry 或授权交付，不发布到公共 npm、PyPI 或 crates.io。第三方依赖仍遵循各自许可证。

## 文档与当前实现

文档分三层：

- 根目录维护共同合同、架构和验收状态。
- 语言包维护本语言公开 API、依赖与资源管理。
- 源码模块的 README 就近说明职责、边界与逐文件用途。

类型、模块划分、并发和资源释放可以不同，共同可观察语义保持一致。

| 实现 | 原生实现规格 | 架构与开发细节 |
|---|---|---|
| TypeScript | [native-runtime](typescript/openspec/specs/native-runtime/spec.md) | [typescript/README.md](typescript/README.md) |
| Rust | [native-runtime](rust/openspec/specs/native-runtime/spec.md) | [rust/README.md](rust/README.md) |
| Python | [native-runtime](python/openspec/specs/native-runtime/spec.md) | [python/README.md](python/README.md) |

> 2026-11-02 起三语言按 [rewrite-native-sdks](openspec/changes/archive/2026-11-10-rewrite-native-sdks/proposal.md) 从核心逐特性重写;F1–F12 已全部交付验收,change 于 2026-11-10 归档(遗留对齐项保留在其 tasks.md)。旧实现存档于 `archive/typescript_old/`、`archive/rust_old/`、`archive/python_old/`(只读参考)。各语言 docs/openspec 随重写进度重建;当前语言层文档以各 README 为准。

当前重写按逐项合同推进，状态与证据见[实现矩阵](docs/implementation-matrix.md)。发布基线、版本递增和产物核验步骤见[发布流程](docs/release.md)，版本变更摘要见 [CHANGELOG](CHANGELOG.md)。

- 重写前的 TypeScript 基线 `9253eaf` 曾通过持久生成、workflow、interactive、loop 与 W-05 压缩共 179 项测试；这是旧实现的验收记录。
- BigModel 真实 BYOK 联调也只留有 TypeScript 历史证据，不能代替当前三语言的实际 provider 联调。

先读 [产品需求 PRD](docs/prd/README.md)。

- 需求按 channel 要解决的问题写：持久单次生成、工具 workflow、连续对话，以及已经实现的固定间隔 loop。
- 三个 MVP 只是当时的实施顺序，交付记录和仍未做的项在 [delivery-plan](docs/prd/delivery-plan.md)。
- 各能力的合同在 [OpenSpec](openspec/README.md)。
- [本地开发与验证](docs/development.md) 说明当前入口、配置、测试和未验收项。

[Solaris Agent 架构设计](docs/design/README.md) 说明目标技术合同：单进程云端服务、四类通用 channel、JSONL session 和受控对话委派。

- main 只维护可复用的 agent core；告警、威胁狩猎、NL2SQL 等领域应用作为独立消费者依赖 SDK，可放在独立仓库或 workspace 包中。
- 分支及 worktree 只用于开发隔离，不作为核心更新的分发方式。
- 业务数据源、专用依赖、前端和配置由各应用自行装配，不属于 core 路线。
- 文档中的领域场景只作应用侧示例，不构成 core 待交付目标。
- feedback 数据结构、API 约定及其他未确认事项列为 P4 暂缓；文档不承诺依赖 Pi 运行时或库。

从 [docs 文档导航](docs/README.md) 开始：按项目的实现/提交历史研究、跨项目代码组织对照、原始讨论与来源、历史报告与草稿分别归档。

所有结论区分源码事实、作者说明、分析推论与待验证问题；文中说明借鉴来源与机制范围，可借鉴之处不代表采用其代码或依赖。
