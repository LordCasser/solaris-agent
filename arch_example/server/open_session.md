# open_session.py

读取已存在 session 并验证主体/基础访问权，输出受授权的 Session 句柄。它不自动执行 resume，也不应仅因打开而写日志；缺失对象、归属不符及恢复阻塞保持不同错误语义。

## 边界示例

只有半行尾部且完整前缀可读时，open 允许用户查询已有事实；修尾和启动 worker 有各自入口。否则一次页面刷新就可能变更磁盘并重新派发模型。

[所属模块](README.md) · [示例文件](open_session.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
