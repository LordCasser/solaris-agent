# workflow_context.py

一次 `advance` invocation 的受限上下文及资格。输入是 workflow、request 和固定配置，输出是宿主可调用的 request/investigate/save/finish、事实读取入口。它独立于 advance，使业务回调只能操作当前 invocation；过期 context、错误调查归属或停止后调用必须拒绝。

## 边界示例

宿主保存旧 context 再在后续阶段调用 finish，可能采用过期结论。上下文绑定原 invocation 和 checkpoint revision，调用返回后还要在提交时确认拥有该阶段。

[所属模块](README.md) · [示例文件](workflow_context.py) · [相关现行合同](../../../../openspec/specs/workflow-channel/spec.md)
