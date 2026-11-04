# batch.py

输入是原 assistant response 中有序 ToolCall 列表；输出是每个 call 的终态及已配对 tool message，或明确未完成位置。conversation 调它推进模型工具循环。串行边界用于维持确定的副作用顺序和 end 独占，不把普通工具批次变成并行任务；恢复从第一个未闭合 call 继续，不重放已有已确认证据。

## 边界示例

一次模型响应同时要求 end 和普通写工具，非法组合应在任何实际派发前发现并配对拒绝。若只在逐项 dispatch 时才发现，前项的远端副作用可能已发生。

[所属模块](README.md) · [示例文件](batch.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
