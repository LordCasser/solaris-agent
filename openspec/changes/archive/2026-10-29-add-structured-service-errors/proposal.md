# 为服务错误提供结构化定位信息

## Why

需求来自 SDK 需求清单第 8 项，覆盖 C-01 至 C-08 的接入、授权、工具和恢复路径。当前调用方只能看到裸错误 code，无法定位 `conversation-forbidden`、`tool-not-allowed` 或 `delegation-capacity` 的具体来源、上限或目标；只能依赖临时服务端日志。

前置：现有 `session-service`、`tool-conversations` 与 `conversation-delegation` 合同；与后续会话生命周期、活动、reasoning 和 context change 可独立推进。最小范围是在已有错误与结果通路中增加受控 `details`，并贯通 SDK、HTTP、SSE 结果和查询；不新增错误账本或日志 API。

## What Changes

- 为服务错误增加可选、稳定、结构化的 `details`，用于定位触发拒绝的对象及相关边界。
- 保持 SDK 异常、HTTP 错误响应、SSE `result.error` 和历史查询中的错误字段一致。
- 错误细节只包含调用方有权看到的标识和约束信息，不泄露秘密、正文或内部路径。

## Capabilities

### Modified Capabilities

- `session-service`：错误与失败结果对外提供一致的结构化定位信息。

## Impact

公开错误响应结构发生共同语义变化，首次正式发布前仍归入 0.1.0，不登记新 schema 为已交付。已有 code 与 message 保持原义；本 change 不扩展错误分类，不增加重试、错误归一化或默认详情字段。
