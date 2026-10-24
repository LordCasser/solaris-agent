# 文档导航

本仓库保存产品需求、目标架构、外部调研和原始讨论。[PRD](prd/README.md) 与实施计划定义需求和优先级，[OpenSpec](../openspec/README.md) 拆分待实现增量，[架构设计](design/README.md) 解释技术合同。research 与 comparisons 不自动成为产品需求，也不构成采用外部代码或依赖的承诺。

## 从这里开始

| 想看什么 | 入口 |
|---|---|
| 当前实现如何运行、已验证什么、还缺什么 | [本地开发与验收](development.md) |
| 核心需求、次要需求及用户场景 | [产品需求 PRD](prd/README.md) |
| NL2SQL、告警研判、威胁狩猎、固定间隔 loop 的使用过程及架构差异 | [场景对照](prd/README.md#四个使用场景) |
| MVP 顺序、特性优先级和 OpenSpec 对应 | [实施计划](prd/delivery-plan.md) |
| feedback、业务 schema 和 IAM 等暂缓事项 | [待确认清单](prd/deferred-decisions.md) |
| 当前项目的架构主线、channel、上下文、存储、对话委派和四个场景 | [Solaris Agent 架构设计](design/README.md) |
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

```text
docs/
├── prd/            产品需求、MVP 顺序、特性优先级与待确认项
├── design/         架构介绍；service、runtime、validation、references 分专题保存细则
├── research/       按被研究项目归档；实现事实、历史问题与取舍
├── comparisons/    跨项目对照；真实接口、模块树、可借鉴亮点
├── sources/        原始讨论摘录、来源与固定版本清单
└── archive/        早期完整报告和项目草稿；不作为当前方案
```

每个专题自己的 README 管理详细目录，顶层只保留入口。后续同一项目的新增研究放进对应项目目录，不继续在 research 根目录堆文件。

## 证据如何读

- 固定 commit 的代码链接说明实际分析版本；历史 commit 与 HEAD 现态会分别核对。
- 作者记录的理由、代码事实、研究者推论、待复现问题分别标明。
- “测试证据”表示阅读测试及断言；本轮未运行这些外部项目的测试。
- 可借鉴点标明来源、机制范围、代价与适用前提；借鉴机制不代表采用其代码、运行时或库依赖。
- 部分原私有会话正文无法读取，留缺已明确；不伪造完整逐字稿。
