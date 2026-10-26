# Solaris Agent

面向自有云服务器的 TypeScript agent server。四个 OpenSpec change 已验收归档：持久单次生成、固定 workflow 与工具调查、交互式多轮对话、固定间隔 loop。技术验证见[开发记录](docs/development.md)。P0 的 BigModel 真实 BYOK 联调已通过；workflow、interactive 和 loop 使用受控模型、工具与 MCP 验证执行和恢复。

先读 [产品需求 PRD](docs/prd/README.md) 和 [MVP 实施计划](docs/prd/delivery-plan.md)：当前三个 MVP 覆盖持久单次生成、工具 workflow 和交互对话；固定间隔 loop 作为后续独立特性已实现，不新增第四个 MVP。各阶段按 [OpenSpec](openspec/README.md) 组织提案、规格、设计与任务。[本地开发与验证](docs/development.md) 说明当前入口、配置、测试和未验收项。

[Solaris Agent 架构设计](docs/design/README.md) 说明目标技术合同：单进程云端服务、四类通用 channel、JSONL session 和受控对话委派。main 只维护可复用的 agent core；告警、威胁狩猎、NL2SQL 等领域应用放在独立分支及其 worktree 开发。业务数据源、专用依赖、前端和配置由各应用自行装配，不属于 core 路线。文档中的领域场景只作应用侧示例，不构成 core 待交付目标。feedback 数据结构、API 约定及其他未确认事项列为 P4 暂缓；文档不承诺依赖 Pi 运行时或库。

从 [docs 文档导航](docs/README.md) 开始：按项目的实现/提交历史研究、跨项目代码组织对照、原始讨论与来源、历史报告与草稿分别归档。

所有结论区分源码事实、作者说明、分析推论与待验证问题；文中说明借鉴来源与机制范围，可借鉴之处不代表采用其代码或依赖。
