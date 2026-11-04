# response.py

按原 requestRef 读取已提交模型响应与有序内容块；校验块和文本的对应关系并在交付前确认 input/source 权限。它不重新请求模型。

## 边界示例

读正文前先核实主体有基本 session 读取权，再解析 requestRef 并核对原请求材料。这样完全无权的用户不能用 403/404 差异枚举内部响应。

[所属模块](README.md) · [示例文件](response.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
