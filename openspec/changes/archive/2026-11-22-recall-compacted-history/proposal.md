# 从已采用压缩的对话历史召回证据

本项在已交付 W-05（阻塞压缩）与 R-04（固定分支历史）上扩展；辅助合成沿用 C-07 的原预算、M-03 的请求冻结与 U-04 的分组计量。[调查需求](../../../docs/prd/workflow.md) · [分支需求](../../../docs/prd/timeline-rewind.md) · [计量需求](../../../docs/prd/model-usage.md)

## Why

Solaris 持久保留已压缩的原始消息。一次新 answer 可只看到摘要，模型因而可能既记不起一条更正，也找不到原工具回执里的附件引用。已有 `read_artifact` 能分页读取已知引用；找到旧回执以及回答跨多项证据的问题需要访问原对话中被遮蔽的部分。[调查及分页复核](../../../docs/comparisons/on-demand-tools-skills-and-recall.md)

## What Changes

- 在已采用压缩范围的 conversation answer 中提供内置 `recall`。模型按问题查找可核对的原文摘录，也能按引用精读。派发跟随声明该工具的冻结请求。
- 默认执行确定性检索。宿主可在 interactive、workflow 或 loop channel 声明中开启一次无工具的辅助模型合成。已交付证据、歧义、覆盖受限及合成状态均有明确回执。
- 采用、分叉、原文定位、派生材料授权、混合工具配对和冷恢复共用现有 timeline 事实。采样按 `purpose=recall` 归入调用方的已有预算与用量接口。

## Impact

这是待实施的共同变更。对 `tool-conversations@0.2.0`、`timeline-branches@0.1.0`、`usage-statistics@0.1.0` 提出语义扩展。合成策略是宿主静态装配；HTTP 使用量的 `byPurpose` 会出现新枚举。下次交付时递增受影响的独立 schema 并保留已发布映射。分阶段上线和旧名称冲突的处理见[详细设计](design.md)，三语言实施与对照评测见[任务](tasks.md)。整条“找回旧回执 → 按附件引用读完”的验收依赖[可续读附件](../make-artifact-references-readable/proposal.md)。
