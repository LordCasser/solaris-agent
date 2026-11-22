# 让模型按需发现宿主选定的工具

本项扩展 W-01 的普通工具调查路径，沿用 C-01 的宿主装配、C-02 的当前授权与 C-07 的请求预算。依赖已交付的分层工具选择和请求冻结，可与技能发现分别实施。[调查需求](../../../docs/prd/workflow.md) · [基础服务需求](../../../docs/prd/core-service.md)

## Why

同一个调查可能只需一次订单查询，却要在每个 answer 中携带整组低频 MCP 工具的参数定义。宿主已经能按 conversation 限定普通工具，也能按输入进一步收紧名单。缺少的是在这份有效名单内先找用途、再把准确参数交给模型的方式。少量高频工具仍适合从首个请求直接展示。[调查依据与最终裁定](../../../docs/comparisons/on-demand-tools-skills-and-recall.md#查工具与查技能)

## What Changes

- 在宿主已有的 conversation 声明层增加可选 `deferredTools` 名单。默认空。启用时，工具型 answer 用一个串行系统工具 `search_tools({query})` 搜索允许发现的普通工具，返回少量注册名和用途。
- 在同一调查或 turn 的下一次普通 answer 冻结边界，按命中顺序、当前元数据读取权、注册绑定和完整请求预算装入真实 schema。模型以注册原名提交调用，沿原参数准备、当前 execute 授权、MCP 签发、额度、持久派发和配对流程执行。
- 单独冻结搜索回执、实际工具声明和两者的来源。搜索后猜名、刷新漂移、撤权、取消或中断都能按实际已提交的边界解释。新装配保留 `search_tools` 名称，旧冻结请求和历史按原身份读取、恢复。

## Impact

目标共同域为 `tool-conversations`。本项只为延迟工具发现添加专属 requirement。现有的 `session-configuration`、受监督委派、提交者、主轮完成和 W-05 合同分别拥有原输入选择、child 上限、签发、结束协议和压缩采用边界。本项沿用 provider 的原名工具调用协议，独立于目录外的技能、历史和附件能力。[规范增量](specs/tool-conversations/spec.md) · [设计与取舍](design.md)

并行提案分别拥有 `search_skills` / `load_skill`、`recall` 及既有 `read_artifact` 的读页语义。它们与 `search_tools` 共用同一完整请求预算。首次 W-05 replacement 对普通工具继承源冻结表，摘要采用所需的系统读取能力由召回提案决定。[技能](../discover-and-load-skills/proposal.md) · [历史召回](../recall-compacted-history/proposal.md) · [附件分页](../make-artifact-references-readable/proposal.md)

本提案处于设计阶段。实施时评估 `tool-conversations@0.2.0` 的共同语义增量及保留名迁移，按正式发包流程决定目标 schema 和统一包版本。三语言的故障恢复、实际分发产物消费与对照评估列为待验收任务。[验收任务](tasks.md)
