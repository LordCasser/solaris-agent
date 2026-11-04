# response_codec.py

将大型响应正文与记录变更编码为可恢复的附件引用，并在读取时核对长度/摘要。输入是响应内容或引用，输出是 canonical 内容或外部文件引用。它独立于 Journal 的格式控制，避免在日志中重复保存大正文；缺文件、长度或 hash 不符时相关读取/恢复明确失败。

## 边界示例

两个请求即使碰巧返回相同文字，其响应身份仍不同。编码/还原按原 responseRef 和调用配对检查；仅比较文本会把别的 turn 的工具参数绑定到本次调用。

[所属模块](README.md) · [示例文件](response_codec.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
