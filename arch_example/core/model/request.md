# request.py

输入是 context 已组装的消息、选定工具 schema、模型目录身份、调用归属和用途；输出是持久化的逻辑 requestRef 与冻结 payload。generation、conversation、ask 和 compaction 都使用它，但“是否接受结果”仍由各自调用方决定。把 request 与 attempt 拆开，是为了让多次网络派发共享一个不变的业务请求；如果配置在重试前变化，也不能回写旧 request。恢复时先按 requestRef 取回 payload，再检查当前授权，授权通过才可继续派发。

## 边界示例

同一个输入内可能既有主回答又有 ask 和摘要。稳定的 requestRef、用途和归属使它们在恢复和用量统计时能各自找到原身份。

关联职责：[core/context/frozen_payload.py](../context/frozen_payload.md)。

[所属模块](README.md) · [示例文件](request.py) · [相关现行合同](../../../openspec/specs/model-catalog/spec.md)
