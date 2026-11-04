# handle.py

绑定调用主体与具体 session 实例的公开句柄；把 API 调用路由到操作模块。主体绑定在句柄边界，避免把调用方传入的 ID 当成身份。

## 边界示例

某个 Session 已获授权后被删除，同 ID 重新创建不应让旧 handle 又变得可用。使用原对象身份验证存活，才能避免将旧授权带入新工作。

[所属模块](README.md) · [示例文件](handle.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
