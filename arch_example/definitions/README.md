# 公开定义

## 职责

- 本层描述使用方能够装配什么。
- 模型、工具、channel 定义以原生数据类型和 callable 表达，由包根显式导出。
- 构造声明可以执行必要的本地校验。
- 文件 I/O、模型请求、Journal、worker 和 session 状态由实际所有者承担。

## 文件

| 文件 | 职责 |
|---|---|
| [__init__.py](__init__.py) | 汇集受支持的声明导出。 |
| [channel.py](channel.py) | 共同 channel 标签、版本与宿主回调约定。 |
| [generation_channel.py](generation_channel.py)、[workflow_channel.py](workflow_channel.py)、[interactive_channel.py](interactive_channel.py)、[loop_channel.py](loop_channel.py) | 各类定义工厂和类型，执行在 core/execution。 |
| [configuration_options.py](configuration_options.py) | 宿主开放给 session 调用方的有限选项。 |
| [conversation.py](conversation.py) | 模型、指令、工具范围和调查完成条件。 |
| [tool.py](tool.py) | Tool 作者合同，包括参数解析、执行、可选 to_model 与重放声明。 |
| [mcp_tool.py](mcp_tool.py) | 可选 MCP 的作者声明。只有显式使用此入口才加载可选客户端。 |
| [provider.py](provider.py)、[model_catalog.py](model_catalog.py) | 非秘密 provider 配置、精确模型身份及 wire 名映射。 |

## 句柄与授权

- WorkflowContext、Session 和 Submission 是有行为的公开句柄，由其所属执行或 session 模块实现，再由根入口导出。
- 声明中的注解须通过公开类型或必要的前向引用表达，避免定义层反向导入整套执行器。
- 工具 schema 固定后仍须在实际派发时检查当前授权。

[现行 SDK 边界](../../openspec/specs/multilanguage-sdk/spec.md)
