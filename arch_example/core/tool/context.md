# context.py

输入是已提交 call 的 owner、配置键、有效工具集合、deadline 和停止上下文；输出是宿主 execute 回调的一次性 `ToolContext`。dispatch 建好后传给工具，不写入跨调用状态。它与 session handle 拆开，避免工具回调直接取得任意会话写能力；调用完成或 epoch 失效后，该 context 不可用于启动后续副作用。

## 边界示例

宿主处理器收到 ToolContext 时要能判断对应的主体、配置和期限。即使处理器在取消后返回成功，实际采用者仍须核对它的原 invocation。

[所属模块](README.md) · [示例文件](context.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
