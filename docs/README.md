# 文档导航

`docs/` 目录保存四语言共用的产品需求（PRD）、共同架构设计、开发验证指南、跨语言验收台账以及外部参考研究。

## 文档分层职责

项目文档分为三层，各层维护自身边界内的事实，通过链接关联，避免多处重复抄写：

| 层级 | 目录与入口 | 职责范围 |
|---|---|---|
| 根层 | [README.md](../README.md) / [README.zh-CN.md](../README.zh-CN.md)、`docs/`、[openspec/](../openspec/README.md) | 产品范围、分层架构图、共同架构设计、跨语言规格、发布治理与四语言验收状态 |
| 语言包层 | [typescript/](../typescript/README.md)、[rust/](../rust/README.md)、[python/](../python/README.md)、[go/](../go/README.md) | 各语言公开 API（均含默认英文与 `.zh-CN.md` 中文文档）、并发与资源管理、依赖与打包验证 |
| 源码模块层 | 各语言 `src/**/README.md`、`go/internal/**/README.md`、`test(s)/README.md` | 所在目录的职责边界、上下游关系、当前能力与逐文件功能说明 |

分层原则：

1. 根 `openspec/` 定义跨语言共同可观察行为；语言 `openspec/` 定义本语言实现约束并通过链接引用根规格。
2. 共同架构不要求四种语言采用相同的类结构、目录树或内部 JSONL 编码；不能把一种语言的内部结构当作其他语言的规范。
3. 根 `docs/design/` 同时包含已实现的共同机制和明确标记为后续阶段的目标设计（如 HTTP 适配层目标接口、提前压缩、Feedback 改进机制）；当前 SDK 可直接调用的接口以各语言包 `README.md` 和公开导出入口为准。

## 阅读入口

| 关注问题 | 文档入口 |
|---|---|
| **内核级逐层特性与实战用法手册（v1.0.0 推荐首选）** | **[Solaris Agent Kernel Reference Manual](manual/README.md)**（存储与双粒度锁、服务装配/动态热更新/`modelDefaults()`/`bindingFallback` 与三协议、Layers 1–5、1.0.0 稳定公开 API、崩溃恢复与 `forkSession`、错误码目录与 5 套宿主装配范式） |
| 统一 `Conversation` 运行时架构设计原理（存储、拓扑、调度、压缩、HITL、6 层无环 DAG） | [Solaris Agent 架构设计](design/README.md) |
| 进程内 SDK 与宿主 HTTP/SSE 适配层的职责划分 | [原生 SDK 与 HTTP/SSE 参考交付层](design/delivery-reference.md) |
| 本地测试、源码外包消费验证与参考 HTTP 检查命令 | [本地开发与验证](development.md) |
| 版本递增规则、1.0.0 兼容性承诺、发布前检查清单与构建产物记录 | [发布流程与版本记录](release.md) |
| 四语言各项特性的验收状态、测试计数与历史记录 | [跨语言实施与验收矩阵](implementation-matrix.md) |
| 早期产品定位、背景需求与历史演进参考（v0.1–v0.3 四通道基线） | [产品需求 PRD（历史基线）](prd/README.md) · [交付记录](prd/delivery-plan.md) · [待确认清单](prd/deferred-decisions.md) |
| 纵向滚动式网页架构演示（早期基于 design 与 OpenSpec 整理） | [架构演示（HTML）](presentation/solaris-agent-core-deck.html) |

## 目录结构

| 路径 | 内容说明 |
|---|---|
| [docs/manual/](manual/README.md) | **Kernel Reference Manual（v1.0.0）**：按物理存储、服务装配与 Layers 1–5 逐层编写的内核技术参考与多语言使用手册（Schema v7 + 1.0.0 稳定公开 API） |
| [docs/diagrams/](diagrams/README.md) | 架构图 `.html` 源文件与独立 `.svg` 导出产物（运行时分层、L5->L0 源码 DAG、单轮 `BoundaryCommit`） |
| [docs/prd/](prd/README.md) | 产品需求、场景分析、交付记录与暂缓事项 |
| [docs/design/](design/README.md) | 共同架构设计：运行时机制（`runtime/`）、对外服务契约（`service/`）、验证与演进范围（`validation/`）及修订依据（`references/`） |
| `docs/presentation/` | 面向架构汇报的单页 HTML 演示材料，不构成独立规格合同 |
| [docs/research/](research/deepseek-harness/README.md) | 外部相关项目（DeepSeek Harness、Cordis、Pi Durable、Pi coding-agent、Grow）的实现调研与机制拆解 |
| [docs/comparisons/](comparisons/README.md) | 跨项目机制对照：端到端执行链路、压缩与权限机制、代码工程组织对比 |
| [docs/sources/](sources/README.md) | 原始设计讨论摘录、参考资料与分析固定版本清单 |
| `docs/reviews/` | 历次代码审计、独立交叉审查与故障复盘记录（保留当时时点证据） |
| [docs/archive/](archive/README.md) | 早期调研报告与初始设计草稿（只读归档，不代表当前方案） |

## 历史记录与外部研究阅读说明

- `docs/research/`、`docs/comparisons/`、`docs/sources/`、`docs/reviews/` 与 `docs/archive/` 保存当时的调研证据或审查现场记录。其中引用的外部仓库 commit、早期文件路径和历史测试计数用于追溯判断依据，不作为当前四语言 SDK 的实现模板。
- 借鉴外部项目的某项机制不代表引入其运行时、框架或第三方依赖。
