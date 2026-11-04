# __init__.py

装配 session 子系统并导出公开句柄；让公开入口不依赖内部写操作模块的拆分。上游由 server 创建，下游连接 state、句柄和各操作。

## 边界示例

外部需要绑定主体的 Session 和指向原输入的 Submission。内部状态和 commit 会随语言变化，在包边界隐去这些细节才能独立发布 SDK。

[所属模块](README.md) · [示例文件](__init__.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
