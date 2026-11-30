# `runtime/prompts/foundation/` — 基础系统护栏提示词

本叶子目录存放由 [messages.ts](../../context/messages.ts) 与 [selection.ts](../../context/selection.ts) 在 Layer 4a 按对话是否拥有工具动态加载的基础系统护栏文本资产（随 `npm run build` 复制到 `dist/src/runtime/prompts/foundation/`）。

## 文件说明

| 文件 | 用途 |
|---|---|
| [baseline.md](baseline.md) | 纯对话（无工具）场景的基础护栏：区分系统指令与用户材料，遵循输出要求且不捏造事实 |
| [guard.md](guard.md) | 启用工具或多轮协作场景的材料隔离护栏：防止工具回执、技能正文或跨对话消息越权覆盖系统边界 |
