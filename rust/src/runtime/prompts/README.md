# `runtime/prompts/` — 编译期内嵌 Markdown 提示词资产（L4）

本目录存放 8 份与 TypeScript / Python 保持语义对齐的系统提示词 Markdown 资产，经由 [../prompts.rs](../prompts.rs) 的 `include_str!` 编入二进制，并在 `.crate` 打包时由 `scripts/check-package.py` 逐一核验。

## 子目录说明

- [foundation/](foundation/README.md)：基础系统基线与安全护栏提示词
- [runtime/](runtime/README.md)：委派协作、结构化输出提交与任务板使用提示词
- [scheduling/](scheduling/README.md)：异步工具调度与并发限额提示词
- [interaction/](interaction/README.md)：HITL `ask_user` 人机交互提示词
- [compaction/](compaction/README.md)：Layer 4 选择性上下文压缩计划提示词
