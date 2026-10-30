# 暴露可恢复的 session 活动快照与增量

## Why

对应 SDK 需求清单第 4、5、12 项：调用方无法观察主/子 conversation 与工具活动，只能拼接私有工具总线；已完成后 `view.progress` 又为空，调用方不得不猜测内部投影位置。

前置：现有 session-service 查询/观察、interactive history/SSE、committed tool facts 与 conversation-delegation 合同。本 change 与结构化错误、卷独占和 session rebind 可独立推进；管理授权错误时复用其既有合同。最小实现从原 Journal 派生活动快照和增量，稳定进度从 `find_input(request_id).progress` 读取；不另建 activity ledger。

## What Changes

- 增加 session 活动快照与活动增量观察，允许缩小到单个 conversation。
- 以原持久记录派生 conversation/request/tool 的状态；没有 conversation 的直接 request 如实表达。
- 工具活动提供状态摘要，工具参数/结果仍通过现有授权读取入口获取。
- 固定稳定进度读取路径；不暴露 `role`，不把内部日志结构变成 API。

## Capabilities

### Modified Capabilities

- `session-service`：增加 Journal 派生活动快照、增量和范围读取。
- `tool-conversations`：活动工具状态与受控工具值读取配套。

## Impact

新增只读 SDK/HTTP/SSE 投影，不引入持久化事实或共同数据卷格式。首次正式发布前保持 0.1.0，不登记新 schema。活动状态不代替业务结果、权限判断或显式恢复。
