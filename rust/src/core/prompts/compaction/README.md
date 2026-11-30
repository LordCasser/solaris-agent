# `core/prompts/compaction/` — 选择性压缩提示词

本目录存放 Layer 4 选择性上下文压缩的规划提示词模板，由 [../../prompts.rs](../../prompts.rs) 编译期内嵌，并由 [../../context/compaction_plan.rs](../../context/compaction_plan.rs) 注入旁路规划请求。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [selective-plan.md](selective-plan.md) | 指导模型对闭区间逻辑单元（`u_<N>` / `c_<N>`）输出严格覆盖分区 `spans` 的 JSON 压缩计划 |
