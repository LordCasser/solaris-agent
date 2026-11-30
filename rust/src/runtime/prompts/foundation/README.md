# `runtime/prompts/foundation/` — 基础基线与护栏提示词

本目录包含对话系统提示词最底层的基础行为基线与安全护栏模板，由 [../../prompts.rs](../../prompts.rs) 内嵌加载。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [baseline.md](baseline.md) | 通用基础运行基线提示词 |
| [guard.md](guard.md) | 防止伪造工具结果与越权宣称的通用护栏提示词 |
