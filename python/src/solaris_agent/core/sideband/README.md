# `core/sideband/` 模块

Conversation 级非侵入旁路采样原语（Layer 3），作为 `probe`、`conversation_ask`、选择性压缩与召回综合的统一底层机制。

## 文件说明

- `__init__.py`：导出 `run_sideband` 与 `SidebandCommit`。
- `commit.py`：受控写回收集器 `SidebandCommit`（`record_synthetic_exchange`、`commit_compaction_view`、`set_conversation_meta`、`seal`），对已关闭对话自动零写回并在 `on_complete` 结束后立即封口防越权迟写。
- `sideband.py`：`run_sideband` 在单次原子锁内捕获冻结前缀（含动态表面与覆写、冻结技能快照及目标模型模态感知的多模态附件水合或占位降级）并支持在锁内构建 `directive_prompt`；支持 `tools_mode: "inherit" | "disabled"`（默认 `"inherit"` 复用会话锁定 `tools` + `toolChoice: "none"` 以最大程度共享前缀；`"disabled"` 清空 `tools` 并调用 `fold_tool_history_to_text` 将历史工具调用折叠为纯文本；旁路绝不注入 Layer 7 瞬态通知）；在提交锁外执行模型采样与 `on_complete`，随后在锁内执行 `activeBranchId`/分支/单调 `generation` 与边界 CAS 原子写回并返回 `committedSeq`。
