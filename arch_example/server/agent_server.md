# agent_server.py

公开服务级 create/open/list/delete/recover/close 调用面。它把宿主请求委派给独立的 server/session/storage 所有者；返回 Session 或稳定查询结果。未授权和关闭状态在服务入口拒绝，不暴露内部 Journal。

## 边界示例

调用方只需用主体和服务内身份 create/open/list/delete。把 sessions Map 或实现回调暴露为可修改字段，会允许应用绕开原生命周期锁替换正在写入的对象。

[所属模块](README.md) · [示例文件](agent_server.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
