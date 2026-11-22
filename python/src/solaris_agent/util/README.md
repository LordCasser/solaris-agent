# `util/` — 共享无状态基础函数与错误码表

`util/` 存放不依赖任何会话状态、持久化记录或业务策略的横切基础函数：JSON 深拷贝、UUID 生成与格式校验、可注入的全局时钟抽象（`SystemClock`）以及公开服务错误码到状态提示值的映射表（`ERROR_STATUS`）。

## 架构位置与职责边界

本模块处于依赖树的最底层叶子位置，被全包各子模块直接调用：

- **零业务状态**：仅提供数据深拷贝、格式校验、时间换算与静态状态码查表。
- **可注入时钟（`SystemClock` / `use_clock`）**：作为全包唯一的时间与延时唤醒来源，默认绑定 UTC 系统时间与当前 `asyncio` 事件循环的 `call_later`；测试可通过 `use_clock` 注入虚拟时钟，确定性地验证 `loop` 固定节拍与截止时间到期竞争。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口 |
| [json_copy.py](json_copy.py) | 提供 `clone(value)`：通过严格 JSON 往返实现深拷贝并拦截不可序列化对象 |
| [ids.py](ids.py) | 提供 `new_ref()`（生成小写 UUID v4 字符串）与 `is_uuid(value)`（校验标准小写 UUID 格式） |
| [time.py](time.py) | 实现 `SystemClock`、`clock()`、`use_clock(value)`、`now()`（UTC ISO-8601）、`parse`、`epoch_ms`、`iso_at`、`deadline_after`、`seconds_until`、`expired` 与 `call_later` |
| [codes.py](codes.py) | 定义 `ERROR_STATUS` 字典（集中登记全部公开服务错误码对应的状态提示值）与 `status_for(code)` 查找函数 |
