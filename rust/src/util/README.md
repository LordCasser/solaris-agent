# util：横切叶子工具

`util/` 存放不需要知道 session、记录或当前授权的小函数。

## 架构位置与职责边界

非所有权层：凡进入此处都要先回答“为什么没有所有者”。需要决定授权、提交、重试、状态归属或恢复资格的逻辑留在拥有该状态的模块。保持最小，增长即警报。职责参照 [arch_example/util](../../../arch_example/util/README.md)。

父模块声明在 crate 根相邻的 [../util.rs](../util.rs)，本目录不含 `mod.rs`。

## 当前功能

实际用到的叶子：JSON 值深拷贝、UUID 引用生成与小写 UUID 形状判断，以及一个可注入的时间来源。

- `time` 是本 crate 唯一的时刻出处：
  - 持久时间戳 `now()`、epoch 毫秒与 ISO 文本互转（`epoch_ms`/`iso_at`，毫秒精度由 `chrono` 渲染）、绝对期限（F3：从接纳起算的 `deadline_after`、剩余时长 `remaining` 与到期判断 `expired`；无法解析的持久值按已到期处理——停发优于无限等待），加 F8 需要的延时唤醒 `call_later`。
  - 时钟本身是普通数据（`Clock::new(now_fn, arm_fn)` 两个回调），默认装在系统时钟（真实墙钟 + tokio 定时器）上；`use_clock` 与 `Clock` 经 crate 根公开，宿主可换上自己的时间来源，测试据此确定地验证 loop 的固定节拍与期限竞争，而不必等真实时间流过。
  - 唤醒句柄（`Timer`）交回调用方后随时可撤销，已撤销的句柄不再触发。
  - 时间来源是进程级单点，换装须串行进行。

未实现：有界等待、UTF-8 边界等 `arch_example` 列出的其余叶子（无当前使用者）。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`json_copy.rs`](json_copy.rs) | `clone(&Value) -> Value`：交给调用方后与内部记录互不影响。 |
| [`ids.rs`](ids.rs) | `new_ref()` 生成小写 UUID 记录引用；`is_uuid(&str)` 判断小写 UUID 形状。 |
| [`time.rs`](time.rs) | `Clock`/`Timer` 与 `use_clock` 注入点；`now()`/`iso_at`/`epoch_ms`/`deadline_after(ms)` 渲染与解读 UTC ISO-8601 文本；`expired`/`remaining`/`call_later` 判断期限与装唤醒（含假时钟自检）。 |

## 共同合同

- [根 openspec](../../../openspec/)

[上一级](../README.md)