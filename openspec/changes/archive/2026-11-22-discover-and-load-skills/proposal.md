# 让模型按需发现并精确加载会话技能

## Why

宿主已经可以开放一组准确的技能 ID，调用方通过 `values.knowledge` 选中本次输入必须看到的指导。新会话固定 `SKILL.md`，以后每次发送按输入选择读取快照。若把十份偶尔需要的操作手册都这样选中，首轮就要装入十份正文。只选一份则要求调用方事先知道模型会用哪份手册。[现行配置合同](../../specs/session-configuration/spec.md) · [按需工具、技能和历史召回研究](../../../docs/comparisons/on-demand-tools-skills-and-recall.md)

## What Changes

- 宿主可独立声明 `configuration.discoverableSkills`，以精确 ID、简介和适用场景列出允许被模型发现的手册。会话可以另选其中一部分。两种选择共用会话私有快照和 `skill:<id>` 来源，分别固定在输入接纳时。
- 在允许工具的 answer 请求中，小目录显示可读的条目并声明 `load_skill({id})`。大目录先声明 `search_skills({query})`，搜索只交付目录元数据，模型在后续请求用准确 ID 加载完整正文。过大的正文产生有界的失败回执。
- 每次目录披露、精确加载及其衍生材料的再次交付都检查实际来源的当前 `read`。工具回执属于发起它的冻结请求、分支和 conversation，沿用已有的配对、预算、停止和显式恢复合同。模型看到的是参考材料，工具执行权限仍由原工具表和当前授权决定。

## Impact

本项落实 P2 的 C-11（按需加载技能），沿用 C-02 的可信归属与当前读权，以及 C-07 的完整窗口、次数和期限约束。前置能力来自已归档的会话配置与工具批次，当前工作树提供按实际预选正文估算预算的实现。技能发现可独立于工具发现和历史召回交付。generation、workflow direct、无工具摘要沿用各自现有协议，引用文件和脚本不在本项范围内。[PRD 交付计划](../../../docs/prd/delivery-plan.md) · [C-02、C-07](../../../docs/prd/core-service.md) · [会话配置 change](../archive/2026-10-27-add-session-configuration/proposal.md) · [模型预算与绑定](../bind-model-execution/design.md)

两个既有域各自增加技能专属 requirement，另对配置资源的封闭字段表做一次修改。`search_skills` 与 `load_skill` 成为系统保留名，属于面向新注册的破坏性更新。升级前须给同名业务工具改名；已冻结的旧业务调用按原绑定读取与收束。建议两个共同 schema 由 `0.2.0` 各升至 `0.3.0`，合入时与同期变更统一裁定，本提案不登记交付。[session-configuration delta](specs/session-configuration/spec.md) · [tool-conversations delta](specs/tool-conversations/spec.md)

[设计与边界](design.md) · [三语言实施及验收任务](tasks.md)
