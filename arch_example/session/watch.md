# watch.py

建立 input/activity 观察、发送首快照和后续事件，并在每项交付前重新授权；清理订阅但不驱动 session。慢消费者或撤权只影响连接。

## 边界示例

先建立订阅并取得有界快照，交付前再查权。慢客户端越过缓冲能力后可重连补历史，而请求成功与否始终由原输入终态回答。

[所属模块](README.md) · [示例文件](watch.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
