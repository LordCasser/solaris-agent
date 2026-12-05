# `internal/runtime/prompts` — 编译期内嵌运行时提示词资产（L4 叶包）

本包位于 Solaris Go SDK 6 层 DAG 的 **L4 叶层**（仅依赖 Go 标准库 `embed` 与 `strings`，零内部依赖、零运行时文件系统读取），通过 `//go:embed` 将全部 8 份跨语言共享提示词 Markdown 资产直接编译进二进制。

## 职责边界

- 通过 `//go:embed` 内嵌 `foundation/`、`scheduling/`、`runtime/`、`compaction/`、`interaction/` 下的 8 份 Markdown 资产，不依赖运行时工作目录。
- 提供 8 个强类型只读访问函数与返回独立副本的 `All()` 索引映射。
- 注：子目录仅存放被 `*.md` 模式匹配的内嵌提示词资产，避免放入额外 `.md` 说明文件污染嵌入集合。

## 文件说明

| 文件 / 资产 | 功能说明 |
| --- | --- |
| [prompts.go](prompts.go) | `//go:embed` 资产装载与 `Baseline`/`Guard`/`SchedulingBase`/`SubmitOutput`/`Delegation`/`TaskBoard`/`SelectivePlan`/`AskUser`/`All` 访问器 |
| [prompts_test.go](prompts_test.go) | 验证全部 8 份内嵌提示词非空、与 `All()` 一致且副本隔离 |
| [foundation/baseline.md](foundation/baseline.md) | 纯对话基础运行护栏提示词 |
| [foundation/guard.md](foundation/guard.md) | 启用工具/协作时的材料隔离护栏提示词 |
| [scheduling/base.md](scheduling/base.md) | 异步工具调度并发上限与迟到结果说明提示词 |
| [runtime/submit-output.md](runtime/submit-output.md) | 结构化输出契约提交流程提示词 |
| [runtime/delegation.md](runtime/delegation.md) | 跨对话协作工具使用指引提示词 |
| [runtime/task-board.md](runtime/task-board.md) | 可选 `TaskBoard` 维护指引提示词 |
| [compaction/selective-plan.md](compaction/selective-plan.md) | 选择性跨度压缩计划（OpenAI `strict: true`）默认导向提示词 |
| [interaction/ask-user.md](interaction/ask-user.md) | HITL `ask_user` 交互提示词 |
