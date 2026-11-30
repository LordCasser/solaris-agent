# `runtime/prompts/` 模块

位于 L4（执行内核）的随 wheel 打包分发（`pyproject.toml` `package-data`）的系统提示词文本资产与缓存加载器。

## 文件说明

- `__init__.py`：`load_prompt` 及 8 份提示词具名加载函数（`baseline_prompt`、`guard_prompt`、`submit_output_prompt`、`delegation_prompt`、`task_board_prompt`、`ask_user_prompt`、`scheduling_base_prompt`、`selective_compaction_prompt`）。

## 子目录

- [foundation/](foundation/README.md)：基础行为准则（无工具 `baseline.md` / 含工具隔离 `guard.md`）。
- [runtime/](runtime/README.md)：运行时内置契约指引（`submit-output.md`、`delegation.md`、`task-board.md`）。
- [scheduling/](scheduling/README.md)：异步工具调度指引（`base.md`）。
- [compaction/](compaction/README.md)：选择性上下文单元压缩指令（`selective-plan.md`）。
- [interaction/](interaction/README.md)：人工交互 `ask_user` 使用指引（`ask-user.md`）。
