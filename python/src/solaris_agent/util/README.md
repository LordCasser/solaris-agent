# util:横切叶子工具

## 用途:

不需要知道 Session、Records、ToolCall 或当前权限的无业务小函数(JSON 值副本、UUID 包装、UTC 时间戳、期限换算、可注入时钟与唤醒)以及公开错误码的 status 表。

## 架构位置与职责边界:

- 非所有权层,凡进入此处的条目都先回答"为什么没有所有者";保持最小,增长即警报。
  - 凡需决定授权、提交、重试、状态归属或恢复资格的逻辑留在拥有该状态的组件。
  - `codes.py` 只登记 code→status 的映射数据,错误类型与失败原因判断分别归 [errors](../errors/README.md) 和执行组件。
  - 职责详情见 [arch_example/util](../../../../arch_example/util/README.md)。

## 当前功能:

- 叶子已实现:JSON 深拷贝、UUID 引用生成与小写 UUID 形状判断、UTC ISO-8601 时间戳与绝对期限换算、可注入时钟、服务错误码表。
  - 已实现:clone/new_ref/is_uuid/now/parse/epoch_ms/iso_at/deadline_after/seconds_until/expired/call_later/clock/use_clock/status_for;
  - 未实现:arch_example 的有界等待与 `utf8_boundary` 叶子（无调用方 import）。
  - UTF-8 完整字符切分已内联在 [session/tool_value.py](../session/tool_value.py) 的 `_slice`；有界等待在 model attempt 的 `asyncio.wait_for` 与 session 的 stop_wait，不在本目录。

## 时钟:

- `SystemClock` 是唯一默认时钟(`now()` 取 UTC、`call_later(seconds, callback)` 用当前事件循环的 `call_later` 装一次唤醒);`use_clock(value)` 可在进程内替换(测试注入假时钟:可设置瞬时、按需触发已到点的定时器),`clock()` 读回当前时钟。
  - 所有时间叶子(含 `deadline_after`、`seconds_until`、`expired`)都经它取时刻,故期限判定与 loop 定时器在测试中可完全确定。

## 文件

- `__init__.py`:包入口,暂无聚合导出。
- `json_copy.py`:`clone(value)`——JSON 值深拷贝(编码往返)。
- `ids.py`:`new_ref()` 生成小写 UUID 记录引用;`is_uuid(value)` 判断小写 UUID 字符串。
- `time.py`:`SystemClock`(真实时钟:UTC 瞬时 + asyncio 唤醒)、
  - `use_clock`/`clock`(时钟注入与读回)、
  - `now()`(ISO-8601)、
  - `parse(instant)`、
  - `epoch_ms(instant)`/`iso_at(ms)`(固定时点算术用的毫秒换算)、
  - `deadline_after(ms)`、
  - `seconds_until(iso)`、
  - `expired(iso)`(缺省期限为未到)、
  - `call_later(seconds, callback)`(在当前时钟上装唤醒)。
- `codes.py`:`ERROR_STATUS` 集中登记全部公开服务错误码的 status(含固定 History 字符串游标的 `invalid-cursor:400` 与公开配置面的 `invalid-configuration:400`);`status_for(code)` 供 `ServiceError` 缺省取值。

## 共同合同:

[根 openspec](../../../../openspec/)
