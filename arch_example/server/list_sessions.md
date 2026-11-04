# list_sessions.py

按当前主体和指定 channel 分页枚举可见 session metadata。输入是过滤范围与 cursor，输出是有限页；它独立于读取单个 session，避免把目录扫描当成对象授权。每个结果都须按当前 list/read 合同过滤，失权 session 不应泄漏存在性。

## 边界示例

目录扫描找到候选 session 后仍要检查逐项当前权限。使用未授权对象作分页结果或计数，会在正文被遮蔽时仍暴露受限对象的存在。

[所属模块](README.md) · [示例文件](list_sessions.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
