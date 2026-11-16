# 错误合同

## 职责

- `errors/` 区分 SDK 内部可处理的服务错误与对调用方稳定公开的错误投影。
- 执行组件决定失败原因和是否可恢复。
- session 在原调用/输入事实中保存需要恢复的失败。
- HTTP/SSE 与 SDK 句柄按共同字段交付。
- 错误模块不拥有 attempt、ToolCall、授权状态或重试逻辑。

## 文件

- [`service_error.py`](service_error.py) · [文件设计](service_error.md)　承载稳定 code、公开 message、状态码映射与 SSE 编码由使用方包装层负责;SDK 只提供稳定类别与 code/message/details(以及持久失败投影)。原 HTTP 状态码职责已随 http 出包移除和有限 details 的服务错误。
- [`public_error.py`](public_error.py) · [文件设计](public_error.md)　把 service error 或已提交失败事实转换为公开错误形态。

## 合同与语言类型

- 持久输入/工具/服务错误字段见 [session-service](../../openspec/specs/session-service/spec.md) 的结构化服务错误及工具错误详情要求。
- 授权与停止顺序见同 spec 的可信归属/有限取消要求。
- 各语言有自己的 Error/exception 类型和 HTTP 编码：[TypeScript](../../typescript/src/util.ts)、[Python](../../python/src/solaris_agent/errors.py)、[Rust](../../rust/src/error.rs)。
- 本目录描述边界，不要求公共 API 使用同一异常类。

## 跨层检查例子

- 让模型授权明确拒绝一次应返回权限拒绝。
- 让授权暂时无法确认则保持 blocked/返回暂不可用，不能把两者折叠成相同成功或重试结果。
- 再让工具执行结果未知，SDK wait、HTTP 错误和恢复投影必须保留同一个稳定 code/details，同时不含工具参数正文或 credential。
- 对应合同见 [session-service](../../openspec/specs/session-service/spec.md)。
- 测试导航：[TypeScript structured errors](../../typescript/test/core.test.ts)、[Python structured service errors](../../python/tests/test_structured_service_errors.py)、[Rust runtime errors](../../rust/tests/runtime.rs)。

[上一级模块](../README.md) · [完整文件索引](../DIRECTORY.md)
