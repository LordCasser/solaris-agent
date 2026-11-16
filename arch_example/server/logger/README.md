# Logger：宿主诊断回调

## 职责

- logger 只记录运行问题，不承载业务状态。
- SDK 在有明确诊断价值的边界将有限字段交给宿主回调。
- 日志 sink、保留周期、访问控制与转发由宿主持有。
- 它不订阅全部内部状态、不构成可靠事件流，也不用于重放、恢复或 token 汇总。

## 现状

- 当前 Python/TypeScript 提供可选 log 回调。
- Python 配置/调用边界见 [`core/_server.py`](../../../python/src/solaris_agent/core/_server.py)。
- 共同差异说明见[观察设计 14.2](../../../docs/design/service/14-observability.md)。
- Rust 当前没有相同的 ServerOptions 日志字段。
- 下面示例文件仅表示职责位置。

## 文件

| 文件 | 职责、上下游与单列原因 |
|---|---|
| [diagnostic.py](diagnostic.py) · [文件设计](diagnostic.md) | 规定宿主诊断回调可收到的有限字段，并从服务/操作边界交付规范化诊断；适合独立于公开业务错误类型，避免任意异常对象或内部记录被直接序列化。 |

## 字段与失败

- 诊断 code/channel/sessionId 等字段是否存在以具体语言公开选项为准。
- 没有 session 的接纳前拒绝不应伪造 session/input ID。
- 一次 endpoint 断流可留下 attempt 事实及有限运行诊断，但日志不能补出未知 usage，也不能断言远端是否已执行工具动作。
- 宿主若记录公开错误，还须筛选敏感 details。

[上一级模块](../README.md) · [完整文件索引](../../DIRECTORY.md)
