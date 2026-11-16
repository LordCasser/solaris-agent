# Tool：从模型调用到可审计回执

## 职责

- `tool/` 管理模型 ToolCall 的准备、授权、派发、证据保存、模型可见投影、回执配对和恢复。
- 原 ToolCall 身份由模型响应和所属 request 决定。
- `evidence.py` 保存宿主执行的原始结果，`model_projection.py` 派生有界模型可见内容，`receipt.py` 再把 assistant tool-call message 与该调用终态配对。
- 三者是“证据—投影—配对”的单向链：投影不是新证据，配对回执也不能替代原结果。

## 调用路径

- registry 选择已注册且在 channel/conversation 上限内的工具。
- arguments 固定原始与解析参数。
- dispatch 再检查当前执行权并派发。
- evidence 保存返回值或附件。
- model_projection 按输出预算生成结果视图。
- receipt 与原 ToolCall 成对提交。
- conversation 再推进下一次模型请求。
- batch 负责调用顺序和 end 独占。
- 失败恢复不得猜测未确认的副作用。

## 文件职责

- [definition.py](../../definitions/tool.py) · [文件设计](../../definitions/tool.md)　输入由宿主提供的名称、JSON schema、解析/执行回调、可选 `to_model` 和重放特性；输出是注册用的稳定 spec 与不可持久化的 callback 引用。
- [registry.py](registry.py) · [文件设计](registry.md)　输入是宿主注册表、channel 工具上限和 conversation 选择；输出是当前模型可见/可执行的工具定义映射。
- [context.py](context.py) · [文件设计](context.md)　输入是已提交 call 的 owner、配置键、有效工具集合、deadline 和停止上下文；输出是宿主 execute 回调的一次性 `ToolContext`。
- [arguments.py](arguments.py) · [文件设计](arguments.md)　输入是 provider 原始 arguments 字符串、工具 schema 与宿主同步 `parse_arguments`；输出是校验后的独立参数快照及必要的大值 artifact 引用。
- [dispatch.py](dispatch.py) · [文件设计](dispatch.md)　输入是已验证的 call、prepared arguments、一次性 context 和原 deadline；输出是执行结果/异常，之后由 evidence 保存。
- [batch.py](batch.py) · [文件设计](batch.md)　输入是原 assistant response 中有序 ToolCall 列表；输出是每个 call 的终态及已配对 tool message，或明确未完成位置。
- [evidence.py](evidence.py) · [文件设计](evidence.md)　输入是宿主返回的原始 JSON 值、错误标志和结果大小；输出是原始证据（内联值或校验过的 artifact ref），由原 call 持有。
- [model_projection.py](model_projection.py) · [文件设计](model_projection.md)　输入是从 evidence 恢复出的原始结果、工具定义的 `to_model` callback 和模型输出字节上限；先对独立副本执行宿主 `to_model(data)`，再检查返回值为文本并施加 UTF-8 字节上限/附件引用包装，输出只供 tool message 和下一轮模型上下文。
- [receipt.py](receipt.py) · [文件设计](receipt.md)　输入是已持久存在的 assistant response/call 身份、模型可见 tool message、执行 outcome 与错误详情；输出是在一个提交批次中新增 tool message 并闭合原 call 的终态。
- [recovery.py](recovery.py) · [文件设计](recovery.md)　输入是重开时的原 ToolCall、已提交的 prepared 参数、证据、attempt 和重放声明；输出是继续生成 receipt、维持未完成状态或标记外部 outcome unknown。
- [end.py](end.py) · [文件设计](end.md)　输入是 end ToolCall 的参数、调查范围和已提交工具事实；输出是校验通过的候选及原 end callRef。
- [read_artifact.py](read_artifact.py) · [文件设计](read_artifact.md)　输入是原 artifact ref、UTF-8 byte offset/limit、conversation scope 和当前执行资格；输出是有界文本片段与 nextOffset。
- [bound_tool.py](bound_tool.py) · [文件设计](bound_tool.md)　输入是某个 call 对应的工具定义、远端 schema/连接和凭证；输出是独占的 execute/close 句柄，供 dispatch 使用。

可选 MCP 装配见 [mcp/README.md](mcp/README.md)。实现参照：[Python 工具执行](../../../python/src/solaris_agent/core/execution/_tools.py)、[工具公开定义](../../../python/src/solaris_agent/tools.py)、[已提交事实投影](../../../python/src/solaris_agent/core/projection/facts.py)、[ToolCall 持久校验](../../../python/src/solaris_agent/core/_validation.py)；合同：[tool conversations](../../../openspec/specs/tool-conversations/spec.md)、[native runtime](../../../python/openspec/specs/native-runtime/spec.md)；设计：[执行边界](../../../docs/design/runtime/11-execution-boundaries.md)。(实现侧 surface 改名待大改批次)

## 失败例

- 工具执行已产生外部副作用，但进程在证据/回执提交前退出。
- 若工具声明不可安全重放，`recovery.py` 必须将原调用标为未知或沿既定失败路径收尾，不能再次 dispatch；否则一次调用可能造成两次外部变更。
- 模型可见截断也不能损坏事实：证据仍保存原值，projection 只影响模型本轮能看到的片段。

[上一级模块](../README.md) · [完整文件索引](../../DIRECTORY.md)
