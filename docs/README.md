# 文档导航

根目录保存三种语言共用的产品需求、宏观架构、跨语言验收、外部调研和原始讨论。

- [PRD](prd/README.md) 定义范围与优先级。
- [根 OpenSpec](../openspec/README.md) 定义共同功能与接口。
- [架构设计](design/README.md) 解释系统边界和取舍。
- 语言 API、源码结构、并发与资源管理、依赖、安装和部署放在语言目录。
- research 与 comparisons 不自动成为产品需求，也不构成采用外部代码或依赖的承诺。

## 三层文档

| 层次 | 入口与责任 |
|---|---|
| 根 `docs/` 与 `openspec/` | 共同对象、执行与持久化边界、目标服务合同、范围和跨语言验收状态 |
| [TypeScript](../typescript/README.md)、[Rust](../rust/README.md)、[Python](../python/README.md) | 本语言公开 SDK、依赖、资源管理、开发入口和当前限制 |
| 各源码模块的 `README.md` | 模块职责、依赖方向、当前功能与逐文件说明，通过上层源码导航进入 |

- 共同架构不要求三种语言有相同的类、目录树或内部 JSON 编码。
- 语言层说明当前实现怎样满足共同边界，架构债务单独记录；不能把一种语言的惯例当作另外两种语言的实现模板。
- 根 spec 是当前行为合同，根 design 可以包含明确标记的未来目标；语言 spec 是实现约束，语言 docs 解释实现事实与取舍。
- 修改共同功能时维护根合同和逐语言验收，纯语言内部重构只维护该语言层。

## 当前状态入口

- 当前原生重写的代码与文档对应关系、历史审查闭环和 S 系列验收见[实施与验收矩阵](implementation-matrix.md)。
- `0.1.0` 首个正式发布基线、版本递增规则、发布检查与产物记录见[发布流程](release.md)；版本摘要见[CHANGELOG](../CHANGELOG.md)。
- 可用 SDK API 以各语言 README 和公开入口为准。
- [服务接口](design/service/02-api.md)描述应用适配层的共同目标，不能视为重写包已经提供 HTTP 路由。
- research、sources、archive 和历史审查保留当时证据；重写前的语言 `docs/` 与 examples 不再作为当前入口。

## 从这里开始

| 想看什么 | 入口 |
|---|---|
| 当前实现如何运行、已验证什么、还缺什么 | [本地开发与验收](development.md) |
| 0.1.0 发布基线、版本递增和发布操作 | [发布流程与版本记录](release.md) |
| 核心需求、次要需求及用户场景 | [产品需求 PRD](prd/README.md) |
| NL2SQL、告警研判、威胁狩猎、固定间隔 loop 的使用过程及架构差异 | [场景对照](prd/README.md#四个使用场景) |
| 已交付范围、仍未做的项和 OpenSpec 对应 | [交付记录](prd/delivery-plan.md) |
| feedback、业务 schema 和 IAM 等暂缓事项 | [待确认清单](prd/deferred-decisions.md) |
| 当前项目的架构主线、channel、上下文、存储、对话委派和四个场景 | [Solaris Agent 架构设计](design/README.md) |
| 用一册纵向滚动的网页演示讲清需求、内核机制与一次请求的完整链路 | [架构演示（HTML）](presentation/solaris-agent-core-deck.html) |
| 统一反馈、分析及审批发布的候选设计，P4 暂缓 | [Feedback 与改进发布](design/service/09-feedback.md) |
| 从真实输入开始，连续跟到模型、工具、后续循环和最终输出 | [端到端执行路径](comparisons/input-to-completion.md) |
| 在理解主线后，比较压缩、权限、通信等具体机制 | [运行机制对照](comparisons/runtime-mechanisms.md) |
| DSH 踩过哪些坑、为什么修改或回退 | [DeepSeek Harness 历史审计](research/deepseek-harness/README.md) |
| Cordis 插件运行时自身的演进和边界 | [Cordis 上游研究](research/cordis/README.md) |
| 各项目如何拆模块、暴露接口、组织插件代码 | [软件工程与代码组织对照](comparisons/software-engineering/README.md) |
| Pi Durable 的异步压缩、Plan / Document / Task 与控制通道 | [Pi Durable 研究](research/pi-durable/README.md) |
| Pi 经典 CLI/TUI 到 agent-core、provider 和工具的完整路径 | [Pi coding-agent 研究](research/pi-coding-agent/README.md) |
| Grow 的运行控制、Behavior / Role、Sideband、权限与异步压缩 | [Grow 研究](research/grow/README.md) |
| 当时究竟讨论了什么 | [对话与来源](sources/README.md) |
| 早期报告和尚未确认的项目草稿 | [历史材料](archive/README.md) |

## 目录规则

| 路径 | 内容 |
|---|---|
| `docs/prd/` | 产品需求、交付记录与待确认项 |
| `docs/design/` | 共同架构；系统边界、状态归属、接口语义及失败/恢复原则 |
| `docs/presentation/` | 面向汇报的网页演示，内容取自 design 与 OpenSpec，不构成新合同 |
| `docs/research/` | 按被研究项目归档；实现事实、历史问题与取舍 |
| `docs/comparisons/` | 跨项目对照；真实接口、模块树、可借鉴亮点 |
| `docs/sources/` | 原始讨论摘录、来源与固定版本清单 |
| `docs/archive/` | 早期完整报告和项目草稿；不作为当前方案 |

- 历史归档和外部研究保留当时的语言、接口及代码路径，作为来源证据，不作为当前实现模板；它们不因文档分层迁成某种语言的规范。
- 各语言自己的实现说明必须进入本语言 docs。
- 每个专题自己的 README 管理详细目录，顶层只保留入口。
- 后续同一项目的新增研究放进对应项目目录，不继续在 research 根目录堆文件。

## 证据如何读

- 固定 commit 的代码链接说明实际分析版本；历史 commit 与 HEAD 现态会分别核对。
- 作者记录的理由、代码事实、研究者推论、待复现问题分别标明。
- “测试证据”表示阅读测试及断言；本轮未运行这些外部项目的测试。
- 可借鉴点标明来源、机制范围、代价与适用前提；借鉴机制不代表采用其代码、运行时或库依赖。
- 部分原私有会话正文无法读取，留缺已明确；不伪造完整逐字稿。
