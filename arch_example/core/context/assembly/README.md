# Assembly:上下文组装器

> **状态（2026-11-11）**：本分层经独立架构评审判定**不予实现**，理由见 `openspec/changes/close-contract-gaps/tasks.md` 的「assembly 分层评估」条目。术语「时间/环境段」保留为分析框架，不是实施计划。`.py` 骨架已删除。

## 分层

- 代码与资产分离:本目录是组装逻辑,prompts/ 是文本。
- 组装顺序即分层(L0→L3)。
- sections() 是纯函数(输入生效工具集与身份参数,输出段列表)。
- assembler 负责加载资产+填充占位+拼接。

## 冻结约束

- **冻结约束**:时间与环境段在 request 准备时取值,进入 frozen payload。
- 同一 request 的所有 attempt 复用,重试不重取(KV 前缀稳定不变量的一部分)。

## 参照

参照:Grow `crates/codegen/agent/{prompts,src/prompt}` 的资产/组装器分离与 foundation/sections 分层。
