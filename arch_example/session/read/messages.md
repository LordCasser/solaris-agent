# messages.py

从指定 branch/head 的历史索引读取持久公开消息并分页；由 timeline 解析祖先路径，cursor 绑定读取边界。它不拼接原始 prompt 或模型私有上下文。

## 边界示例

interactive 的子调查产生正文，不会因此出现在主对话的公开聊天历史。分页依据持久位置恢复顺序；未采用的流预览不能占一个正式消息位置。

[所属模块](README.md) · [示例文件](messages.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
