# Solaris Agent

面向自有云服务器的 agent SDK monorepo。开发者在对应语言内装配 channel、模型、工具和认证授权，再部署自己的服务。三种原生实现遵循根 [OpenSpec](openspec/README.md) 的共同功能与接口合同，内部架构按本语言设计。

| 目录 | 内容 |
|---|---|
| [typescript/](typescript/) | TypeScript SDK、测试和 Docker 部署入口 |
| [rust/](rust/) | Rust crate、异步运行时与 HTTP 接口 |
| [python/](python/) | Python package、异步运行时与 HTTP 接口 |
| [openspec/](openspec/) | 三语言共同的功能、HTTP 接口与执行语义 |
| [docs/](docs/) | 共同架构、产品范围、跨语言验收与研究依据 |

## 版本与兼容性

当前整体开发版本为 **`0.1.0`**，TypeScript、Python、Rust 包版本均为 `0.1.0`。这里记录仓库开发基线，不表示这些包已经发布到 registry。

首次正式打包发布前的所有修改均归入 `0.1.0` 初始版本，不因内部重构、接口调整或本地打包验证递增整体、包或 schema 版本。首次正式发布后，才按以下规则递增版本；已发布版本及其 schema 定义不再原地修改。

| 整体版本 | TypeScript 包 | Python 包 | Rust crate | 状态 |
|---|---|---|---|---|
| `0.1.0` | `0.1.0` | `0.1.0` | `0.1.0` | 初始版本开发中，尚未正式打包发布 |

- **`0.x.x` 快速开发期**：允许明确声明破坏性更新，不要求后向兼容。变更说明须列出受影响的公开 API、共同 schema、执行语义或持久数据，以及下游需要采取的升级动作；不为旧版本预建兼容层。
- **从 `1.0.0` 起**：必须评估并维护兼容性，同一大版本内默认保持兼容，常规破坏性更新尽量延期到下一个大版本边界。确实无法延期时，须明确说明原因、影响、升级路径和兼容性验证，不能以小版本更新隐藏破坏性变化。

共同数据契约各自使用独立的 schema 版本，标注在对应根 spec 中。以下是本次首次登记的 schema 基线，不追认历史归档为带 schema 版本的发布；同一整体版本可包含多个不同版本的 schema。

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.1.0` | `session-service` | `0.1.0` | [session、输入、观察与结构化错误的共同数据及语义](openspec/specs/session-service/spec.md) |
| `0.1.0` | `session-configuration` | `0.1.0` | [有限配置选项、skills 目录选择、输入冻结与共享执行预算](openspec/specs/session-configuration/spec.md) |
| `0.1.0` | `generation-channel` | `0.1.0` | [generation channel 的共同定义、输入输出约束](openspec/specs/generation-channel/spec.md) |
| `0.1.0` | `workflow-channel` | `0.1.0` | [workflow 定义、必备 end、工具事实读取、检查点与进度](openspec/specs/workflow-channel/spec.md) |
| `0.1.0` | `interactive-channel` | `0.1.0` | [interactive channel 的共同定义、消息历史与正文事件](openspec/specs/interactive-channel/spec.md) |
| `0.1.0` | `loop-channel` | `0.1.0` | [loop channel 的共同定义、调度视图与轮次输入](openspec/specs/loop-channel/spec.md) |
| `0.1.0` | `tool-conversations` | `0.1.0` | [本机/MCP 工具定义、结构化执行事实与结果配对](openspec/specs/tool-conversations/spec.md) |
| `0.1.0` | `timeline-branches` | `0.1.0` | [同文件分支、安全点、rewind、固定历史与显式续行](openspec/specs/timeline-branches/spec.md) |
| `0.1.0` | `model-catalog` | `0.1.0` | [provider/model 唯一身份、wire 映射、冻结请求与授权](openspec/specs/model-catalog/spec.md) |
| `0.1.0` | `usage-statistics` | `0.1.0` | [逐字段确认、token 与缓存覆盖、session 只读统计](openspec/specs/usage-statistics/spec.md) |
| `0.1.0` | `conversation-delegation` | `0.1.0` | [父子并行、事件驱动观测、局部取消、ask/send 与权限及代数边界](openspec/specs/conversation-delegation/spec.md) |

schema 版本目前由规格和本表声明，不新增 HTTP/SSE 的 `schemaVersion` 字段，也不声明已提供独立的 JSON Schema 文件。它标识共同数据结构及其语义，不统一三种语言的类、函数或内部记录编码。`channel.version` 与响应中的 `contentVersion` 是应用内容配置版本，JSONL 的 `version` 是语言内部记录格式，`implementationHash` 是执行代码依赖标识，均不能代替 schema 版本。

首次正式发布后，整体版本、语言包版本与 schema 版本分别管理：只修复语言内部实现且合同不变时，schema 不升版；共同结构或语义变化时更新受影响的 schema。`0.x` schema 发生破坏性变化时递增次版本；从整体 `1.0.0` 起，纳入稳定承诺的 schema 使用 `1.0.0` 或更高版本，兼容新增递增次版本，不兼容变化递增主版本，并遵守整体版本的兼容性约束。发布时追加整体版本、三语言包版本及 schema 的明确映射，保留旧发布记录，历史合同链接到对应发布 tag，不通过版本号相等推断对应关系。完整规则见[共同 SDK 规格](openspec/specs/multilanguage-sdk/spec.md)。

兼容性承诺不绕过当前授权、冻结请求或实现依赖检查；现阶段代码升级仍遵循[既有工作处理与恢复规则](docs/design/runtime/04-storage.md#45-恢复过程)。

## 作为核心 SDK 使用

业务项目独立管理 channel、提示词、输入输出校验、工具、IAM 和部署，通过所选语言的公开包入口装配核心。SDK 负责持久接纳、调度、上下文、观察、停止与恢复。业务项目不复制 runtime 源码，也不依赖内部日志、队列或记录类型；核心更新通过更新包版本、锁文件及重新部署采用。

workflow 与 interactive 共用父子 conversation 委派，loop 继承 workflow 能力。channel 配置 `delegation.targets`、`maxGeneration` 和 `maxChildren`；父级使用 create/observe/cancel 管理多个并行子项，以 ask/send 问询或补充材料。`observe(wait=true)` 挂起原工具调用，等待期间不采样、不占模型或外部工具许可。权限只能沿父子关系收紧，创建代数在工具装配和实际提交两处检查。

channel 可通过 `configuration` 声明公开选择：特定 conversation 的指令预设、模型、输出预算和工具，以及输入预算、委派限制与 skills。GET/PUT session 的 `/configuration` 资源只返回声明选项和选择值；输入接纳后固定配置，排队、委派和恢复均沿用原选择。开放的模型／工具调用预算由该输入及全部子项共享。`knowledge` 选择器使用宿主 skills 根目录下的相对目录 ID，如 `software-engineer/archtecture`；宿主路径、指令及技能正文不公开。接口与失败规则见[共同合同](openspec/specs/session-configuration/spec.md)。

初始版本的公共入口：TypeScript 通过 `createAgentServer` 创建服务，`AgentServer`、`Session`、`Submission` 为类型入口；Python 运行态属性使用私有约定；Rust 从 crate 根导入支持的类型和函数，`journal`、`history` 等内部模块不公开。具体安装和装配示例见 [TypeScript](typescript/README.md)、[Python](python/README.md)、[Rust](rust/README.md)。

用户 native/MCP 工具通过全局 `registeredTools`（Python/Rust 采用惯用拼写）注册；`channel.tools` 定义上限，创建 conversation 时 `tools` 省略继承上限、显式空集合禁用用户工具、显式列表取交集。系统工具按场景注入。workflow 的具名普通配置使用 `configurations`，不再提供独立 role 或 `modelTools`；旧装配需更新 API。当前 SDK 能力、审查闭环和验收进度见 [OpenSpec 实施顺序](openspec/README.md#sdk-更新实施顺序2026-10-29)。

workflow 调查配置需定义结束候选 schema；SDK 自动提供本机 `end` 工具及 system prompt 完成约束。有效 end 保存证据和成功回执后交付结构化候选，不额外采样结束语。父流程通过公开 SDK 读取所属调查的工具事实，再决定业务校验和阶段推进。本机业务工具不依赖 MCP；可选 MCP 适配沿用同一执行合同。无工具直接请求、generation 和 interactive 保持各自完成方式。

调查正常输出文本但漏调 end 时，SDK 保存原回答并追加固定运行时反馈，在原调查、期限和模型调用额度内继续纠正。持续遗漏仍会耗尽原预算；已有工具结果不会因纠正或进程恢复而重新执行，已提交终态不会被复活。

interactive/workflow 支持从已提交安全点 rewind：同一 session 文件保留冻结的原分支，新分支共享截点历史。切换只准备状态；interactive 接纳新输入，workflow 显式提交 continuation。新接纳和取消须带 branchId；旧输入、历史页和 SSE 保持原边界。上下文压缩不剪断提交链，分块共享索引避免热读时展开完整历史。现有内部日志不作自动迁移，旧数据卷离线保留。

当前生命周期采用 create/open 分工、宿主显式 recover/resume；interactive 在安全边界显式 rebind，支持 metadata/list/delete 和数据卷单 owner 锁。公开读取包括输入 progress、activity/tool/reasoning SSE、response/context 与 session usage。工具参数与大正文按原请求引用持久化，解析参数保留独立快照；所有已确认 SDK 审查问题的当前状态见[验收矩阵](docs/implementation-matrix.md)。

steer/interrupt、手动或提前压缩、权限模型分类、并行工具批次、load_skill/preloadSkills、额外内置协议、通用 hook、跨 session report 和 feedback 尚未交付。目标设计不构成可用配置或路由；当前接口见[服务 API](docs/design/service/02-api.md)。

本地验证使用 npm tarball、Python wheel/sdist 与 Rust crate；[SDK 验证与打包流程](docs/development.md#sdk-包消费与发布检查)说明独立安装、版本/schema 检查和 CI 产物。实际 registry 地址、访问权限及许可证由项目发布配置确定，本地打包不构成正式发布。

## 文档与当前实现

文档分两层：根目录解释“对外提供什么、哪些行为必须一致”；语言目录解释“怎样用本语言实现”。各语言的类型、模块划分、并发、资源释放和依赖选择可以不同，不能改变共同合同。

| 实现 | 原生实现规格 | 架构与开发细节 |
|---|---|---|
| TypeScript | (重写中,见 rewrite-native-sdks) | [typescript/README.md](typescript/README.md) |
| Rust | (重写中,见 rewrite-native-sdks) | [rust/README.md](rust/README.md) |
| Python | (重写中,见 rewrite-native-sdks) | [python/README.md](python/README.md) |

> 2026-11-02 起三语言按 [rewrite-native-sdks](openspec/changes/rewrite-native-sdks/proposal.md) 从核心逐特性重写;旧实现存档于 `typescript_old/`、`rust_old/`、`python_old/`(只读参考)。各语言 docs/openspec 随重写进度重建;当前语言层文档以各 README 为准。

三种语言已补齐共享规格，逐项状态与验证证据见[实现矩阵](docs/implementation-matrix.md)。TypeScript 基线 `9253eaf` 已包含持久生成、workflow、interactive、loop 和 W-05 阻塞压缩，迁移后 179 项测试通过。P0 的 BigModel 真实 BYOK 联调仅在 TypeScript 验证过；受控测试不代表其他语言已完成真实 provider 联调。

先读 [产品需求 PRD](docs/prd/README.md) 和 [MVP 实施计划](docs/prd/delivery-plan.md)：当前三个 MVP 覆盖持久单次生成、工具 workflow 和交互对话；固定间隔 loop 作为后续独立特性已实现，不新增第四个 MVP。各阶段按 [OpenSpec](openspec/README.md) 组织提案、规格、设计与任务。[本地开发与验证](docs/development.md) 说明当前入口、配置、测试和未验收项。

[Solaris Agent 架构设计](docs/design/README.md) 说明目标技术合同：单进程云端服务、四类通用 channel、JSONL session 和受控对话委派。main 只维护可复用的 agent core；告警、威胁狩猎、NL2SQL 等领域应用作为独立消费者依赖 SDK，可放在独立仓库或 workspace 包中。分支及 worktree 只用于开发隔离，不作为核心更新的分发方式。业务数据源、专用依赖、前端和配置由各应用自行装配，不属于 core 路线。文档中的领域场景只作应用侧示例，不构成 core 待交付目标。feedback 数据结构、API 约定及其他未确认事项列为 P4 暂缓；文档不承诺依赖 Pi 运行时或库。

从 [docs 文档导航](docs/README.md) 开始：按项目的实现/提交历史研究、跨项目代码组织对照、原始讨论与来源、历史报告与草稿分别归档。

所有结论区分源码事实、作者说明、分析推论与待验证问题；文中说明借鉴来源与机制范围，可借鉴之处不代表采用其代码或依赖。
