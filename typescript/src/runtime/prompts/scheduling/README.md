# `runtime/prompts/scheduling/` — Layer 2 统一异步调度静态提示词

本叶子目录存放由 [scheduleProjection.ts](../../scheduler/scheduleProjection.ts) 渲染并在 Layer 4a 同源注入（仅在启用 `toolScheduling` 时加载）的统一异步工具调度静态前缀资产。

## 文件说明

| 文件 | 用途 |
|---|---|
| [base.md](base.md) | 单一自动重叠异步调度说明模板（预算 ≤320 字节，`{{limit}}` 替换为并发槽位上限，说明并行声明、`running`/`queued` ACK 与迟到结果交付语义） |
