# `core/prompts/` — 内置提示词资产目录

本目录存放 Solaris Agent Rust SDK 编译期通过 `include_str!` 内嵌的 8 份系统提示词资产，在构建模型请求与旁路规划时按当前对话能力动态拼接。对应加载入口为同级 [../prompts.rs](../prompts.rs)。

## 子目录说明

- [foundation/](foundation/README.md)：基础系统提示词与安全护栏（`baseline.md`、`guard.md`）
- [runtime/](runtime/README.md)：运行时内置能力说明（`delegation.md`、`submit-output.md`、`task-board.md`）
- [scheduling/](scheduling/README.md)：异步工具调度协议说明（`base.md`）
- [compaction/](compaction/README.md)：Layer 4 选择性上下文压缩规划提示词（`selective-plan.md`）
- [interaction/](interaction/README.md)：Layer 5 人机交互 `ask_user` 工具使用说明（`ask-user.md`）
