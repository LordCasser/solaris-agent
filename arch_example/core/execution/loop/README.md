# Loop

## 职责

- loop 在一个 session 中按固定间隔启动有限 workflow 轮次。
- 首次外部输入由 session 同批保存原输入和调度锚点；之后由运行时根据持久 `anchorAt` 与间隔接纳可信的定时输入。
- `schedule.py` 计算时点，`round.py` 建立独立 submission 并推进 workflow，`loop_context.py` 向宿主回调提供轮次操作。
- session 是调度和 Journal 状态的唯一所有者；channel 不持有第二套定时数据库。

## 文件

- [`definition.py`](../../../definitions/loop_channel.py) · [文件设计](../../../definitions/loop_channel.md)　声明 interval 与每轮 workflow 配置。
- [`schedule.py`](schedule.py) · [文件设计](schedule.md)　根据持久锚点、间隔和当前时刻计算下一个应接纳的时间点。
- [`round.py`](round.py) · [文件设计](round.md)　在到点后持久接纳一轮，创建隔离的 workflow 检查点并驱动至终态，再推进下一时点。
- [`loop_context.py`](loop_context.py) · [文件设计](loop_context.md)　封装单轮宿主回调可用的调度来源、输入和 workflow 操作。

## 生命周期

- 启动、取消、空闲恢复和关闭仍由 session/server 控制：关闭保留调度位置，恢复跳过已错过时点，取消覆盖未来触发。
- 见 [loop-channel](../../../../openspec/specs/loop-channel/spec.md) 和 [session-service](../../../../openspec/specs/session-service/spec.md)。
- 当前 SDK 入口和原生调度实现可对照 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。

## 可判断的恢复检查

- 设锚点为 `t0`、间隔为 `I`，让一轮运行跨过 `t0+I` 与 `t0+2I`，该 session 只能保留一个活动轮。
- 轮次收尾后取**严格晚于收尾时间的下一个固定时点**(不补跑错过的时点;10:00 启动、间隔 1h、11:20 收尾→下一轮 12:00),与设计 3.5"不补跑错过的时间点"一致，不补跑两轮。
- 另在空闲离线后重开，必须跳过所有已过时点；停止后不能再被 timer 接纳。
- 边界见 [固定节拍和不重叠](../../../../openspec/specs/loop-channel/spec.md) 与 [关闭/恢复](../../../../openspec/specs/session-service/spec.md)。
- 回归导航：[TypeScript loop recovery](../../../../typescript/test/loop-recovery.test.ts)、[Python runtime audit](../../../../python/tests/test_runtime_audit.py)、[Rust runtime](../../../../rust/tests/runtime.rs)。

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)
