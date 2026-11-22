# `core/context/prompts/` — 编译期嵌入的系统提示词文本资产

`prompts/` 存放随 `solaris-agent` Rust crate 编译并分发的内置系统提示词模板。将固定系统护栏与压缩摘要指令作为独立 Markdown 文本维护，并通过 `include_str!` 在编译期嵌入二进制中，避免运行期产生外部文件路径依赖。

## 架构位置与职责边界

本目录的父模块声明位于 [../prompts.rs](../prompts.rs)，由上层 [core/context/messages.rs](../messages.rs) 和 [core/context/compaction.rs](../compaction.rs) 在组装模型请求时直接读取。

## 文件说明

| 文件路径 | 功能说明 |
|---|---|
| [../prompts.rs](../prompts.rs) | 父模块声明，连接 `foundation` 与 `compaction` 两个子模块 |
| [foundation.rs](foundation.rs) | 通过 `include_str!` 导出基础围栏常量 `BASELINE` 与材料隔离围栏常量 `GUARD` |
| [foundation/baseline.md](foundation/baseline.md) | 无工具基础系统护栏文本：要求模型区分系统指令与用户材料，按要求输出且不捏造事实 |
| [foundation/guard.md](foundation/guard.md) | 材料隔离系统护栏文本：防止外部输入、工具回执或技能文本覆盖系统权限边界 |
| [compaction.rs](compaction.rs) | 通过 `include_str!` 读取并规范化阻塞压缩摘要指令模板 |
| [compaction/summary.md](compaction/summary.md) | 阻塞上下文压缩（`summary`）专用系统指令：规定摘要必须输出的五个固定章节标题及 `[ref:ID]` 引用格式 |
