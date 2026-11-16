# loop:loop channel 的单轮执行

## 用途:

F8 loop 执行策略——一轮 loop 的工作就是一次普通 workflow 输入:自己的 submission、自己的检查点、自己的对话树。

## 架构位置与职责边界:

- 本包是 [core/execution](../README.md) 的第四种策略,被 session 的驱动任务按 `kind == "loop"` 调用。
  - 轮次执行本身不区分 channel:阶段推进、隔离调查、end 候选、工具配对全部由 [workflow](../workflow/README.md) 承担。
  - 调度(锚点、固定时间点、下一轮接纳、停止、恢复重算)不在本包,归 [session/loop](../../../session/README.md) 与 [records/loop](../../../records/README.md);本包不拥有定时器、输入幂等或停止决定。

## 当前功能(F8):

- `run.run_loop(session, submission, record)`:把一轮 loop 委托给 `run_workflow` 驱动到持久终态。
  - 轮次的调度推进与其终态在**同一批次**提交(见 `session/loop.py` 的 `terminal_changes`),所以执行侧不记任何定时器状态:成功、失败、blocked 或取消的轮次都已带上它留给调度的下一步。
  - 单轮失败不就地重试——下一轮就是下一个固定时间点。

## 文件

- `__init__.py`:包入口,再导出 `run_loop`。
- `run.py`:单轮驱动入口(委托 `run_workflow`,写明轮次与调度的提交边界)。

## 共同合同:

- [根 openspec](../../../../../../openspec/) ·
  - [loop-channel](../../../../../../openspec/specs/loop-channel/spec.md) ·
  - [workflow-channel](../../../../../../openspec/specs/workflow-channel/spec.md)
