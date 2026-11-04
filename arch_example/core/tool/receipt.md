# receipt.py

输入是已持久存在的 assistant response/call 身份、模型可见 tool message、执行 outcome 与错误详情；输出是在一个提交批次中新增 tool message 并闭合原 call 的终态。它由 batch 在证据已保存并投影后调用。对普通工具，receipt 不声称 assistant 首次声明 ToolCall 也在此时提交：原 responseRef/providerCallId 先前已经把 call 绑定到 assistant 响应；本次批次只补对应 tool message 和 call outcome。这样崩溃恢复可由原 response 与 evidence 补齐回执，且不存在只存 tool message、未闭合 call 的中间可见状态。

## 边界示例

只保存证据时，assistant 声明的调用仍在等一个 tool 消息；先发回执再保存终态也会让恢复无法判断。将对应 tool 消息与调用闭合事实一起提交，下一次模型请求才可使用该批次。

关联职责：[core/tool/model_projection.py](model_projection.md) · [core/conversation/react_loop.py](../conversation/react_loop.md)。

[所属模块](README.md) · [示例文件](receipt.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
