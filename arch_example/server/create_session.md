# create_session.py

授权初始化并提交初始 metadata/configuration。输入为 channel、sessionId、principal 和 metadata，输出为新或原有 session 句柄。它独立于 open，只有创建拥有初始化写入；相同身份重试必须回到原对象，授权等待后需检查创建资格。

## 边界示例

客户端丢失首次成功响应后重试，同 ID 已存在就返回原 session。不能在重试中用新 metadata 或当前部署配置覆盖首个已提交 init。

[所属模块](README.md) · [示例文件](create_session.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
